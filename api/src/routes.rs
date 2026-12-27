use crate::ids::{Id, User};
use crate::{
    auth::Auth,
    collection::{self, Collection, PlaylistIndex, PlaylistOption, SavedState},
    config::Config,
    home,
    models::{ArtistInfo, AuthStatus, Card, Home, Me, image, s},
    plan::{Item, Plan, is_local},
    player::Engine,
    web::WebApi,
};
use axum::{
    Json, Router,
    extract::{Path, Query, State, WebSocketUpgrade, ws::Message},
    http::StatusCode,
    response::{IntoResponse, Response},
    routing::{get, post},
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};
use tokio::sync::RwLock;

const CACHE_TTL: Duration = Duration::from_secs(300);

pub struct AppState {
    pub config: Config,
    pub auth: Arc<Auth>,
    pub web: WebApi,
    pub engine: Arc<Engine>,
    booting: AtomicBool,
    me: RwLock<Option<Me>>,
    home: RwLock<Option<(Instant, Home)>>,
    library: RwLock<Option<(Instant, Vec<Card>)>>,
    collections: RwLock<std::collections::HashMap<String, (Instant, Collection)>>,
    /// One load at a time for each list: the others wait for its answer.
    loading: std::sync::Mutex<std::collections::HashMap<String, Arc<tokio::sync::Mutex<()>>>>,
    index: PlaylistIndex,
    tiles: RwLock<Option<(Instant, Vec<crate::search::Tile>)>>,
    releases: RwLock<Option<(Instant, Vec<home::Release>)>>,
    saved: crate::saved::Saved,
    artists: crate::cards::Cards,
    queue: RwLock<Option<crate::extras::KeptQueue>>,
    words: crate::words::Finder,
    /// The words of the last songs, so that opening them again asks nobody.
    shown_words: tokio::sync::Mutex<std::collections::VecDeque<(String, crate::extras::Lyrics)>>,
    searches: RwLock<std::collections::HashMap<String, (Instant, crate::search::SearchResults)>>,
    me_turn: tokio::sync::Mutex<()>,
    library_turn: tokio::sync::Mutex<()>,
    refreshing: std::sync::Mutex<std::collections::HashSet<&'static str>>,
    indexed_at: RwLock<Option<Instant>>,
    pub local: Arc<crate::local::Library>,
}

const STALE_LIMIT: Duration = Duration::from_secs(24 * 3600);

fn disk_path(name: &str) -> std::path::PathBuf {
    crate::config::Config::data_dir().join(format!("{name}.json"))
}

fn disk_load<T: serde::de::DeserializeOwned>(name: &str) -> Option<(Instant, T)> {
    let raw = std::fs::read(disk_path(name)).ok()?;
    let value: Value = serde_json::from_slice(&raw).ok()?;
    let saved = value.get("saved_at")?.as_u64()?;
    let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).ok()?.as_secs();
    let age = Duration::from_secs(now.saturating_sub(saved));
    if age > STALE_LIMIT {
        return None;
    }
    let data = serde_json::from_value(value.get("data")?.clone()).ok()?;
    Some((Instant::now().checked_sub(age).unwrap_or_else(Instant::now), data))
}

fn disk_save<T: serde::Serialize>(name: &str, data: &T) {
    let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map(|d| d.as_secs()).unwrap_or(0);
    if let Ok(raw) = serde_json::to_vec(&json!({ "saved_at": now, "data": data })) {
        let _ = std::fs::write(disk_path(name), raw);
    }
}

type Shared = State<Arc<AppState>>;

impl AppState {
    pub fn new(config: Config, auth: Arc<Auth>) -> Arc<Self> {
        let web = WebApi::new(auth.clone());
        Self::with(config, auth, web)
    }

    fn with(config: Config, auth: Arc<Auth>, web: WebApi) -> Arc<Self> {
        let local = Arc::new(crate::local::Library::load());
        let engine = Engine::new(&config, auth.clone(), web.clone(), local.clone());
        Arc::new(Self {
            web,
            config,
            auth,
            engine,
            booting: AtomicBool::new(false),
            me: RwLock::new(None),
            home: RwLock::new(disk_load("home")),
            library: RwLock::new(disk_load("library")),
            collections: RwLock::new(Default::default()),
            loading: std::sync::Mutex::new(Default::default()),
            index: PlaylistIndex::default(),
            tiles: RwLock::new(None),
            releases: RwLock::new(None),
            saved: Default::default(),
            artists: Default::default(),
            queue: RwLock::new(None),
            words: Default::default(),
            shown_words: Default::default(),
            searches: RwLock::new(Default::default()),
            me_turn: tokio::sync::Mutex::new(()),
            library_turn: tokio::sync::Mutex::new(()),
            refreshing: std::sync::Mutex::new(Default::default()),
            indexed_at: RwLock::new(None),
            local,
        })
    }

    /// A list was changed here: what was seen of it is no longer true.
    async fn forget_page(&self, key: &str) {
        self.collections.write().await.remove(key);
        crate::pages::forget(key).await;
    }

    async fn library_stale(&self) {
        *self.library.write().await = None;
    }

    fn begin_refresh(&self, name: &'static str) -> bool {
        self.refreshing.lock().map(|mut set| set.insert(name)).unwrap_or(false)
    }

    fn end_refresh(&self, name: &'static str) {
        if let Ok(mut set) = self.refreshing.lock() {
            set.remove(name);
        }
    }

    pub async fn boot(self: Arc<Self>, interactive: bool) {
        if self.booting.swap(true, Ordering::SeqCst) {
            return;
        }
        let state = self.clone();
        if let Err(e) = tokio::spawn(async move { state.run_boot(interactive).await }).await {
            tracing::error!("boot panicked: {e}");
            self.engine.set_error(Some("playback crashed while starting".into())).await;
        }
        self.booting.store(false, Ordering::SeqCst);
    }

    async fn run_boot(self: &Arc<Self>, interactive: bool) {
        if !self.auth.has_session().await {
            if !interactive {
                return;
            }
            if let Err(e) = self.auth.login().await {
                tracing::error!("login failed: {e:#}");
                return;
            }
        }
        let state = self.clone();
        tokio::spawn(async move { state.refresh_index().await });

        if let Err(e) = self.engine.start_player(&self.config).await {
            tracing::error!("web player failed to start: {e:#}");
            self.engine.set_error(Some(format!("{e:#}"))).await;
        }

        if !self.engine.has_credentials() && !interactive {
            tracing::warn!("no saved library session; Spotify-made playlists and pins need one");
            return;
        }
        if let Err(e) = self.engine.start_session(&self.config.spotify.redirect_uri, interactive).await {
            tracing::warn!("library session: {e:#}");
        }
    }

    async fn save(&self, uri: &str, saved: bool) -> anyhow::Result<()> {
        let web = match uri.strip_prefix("spotify:track:") {
            Some(id) => collection::set_liked(&self.web, id, saved).await,
            None if uri.starts_with("spotify:local:") => Err(anyhow::anyhow!("local files are saved through the library session")),
            None => collection::set_library_item(&self.web, uri, saved).await,
        };
        let Err(web_err) = web else {
            self.saved.changed(uri, saved).await;
            return Ok(());
        };
        let Some(session) = self.engine.session().await else { return Err(web_err) };
        crate::native::collection_write(&session, uri, saved)
            .await
            .inspect_err(|e| tracing::warn!("save {uri} via web: {web_err:#}; native: {e:#}"))?;
        self.saved.changed(uri, saved).await;
        self.forget_page("collection:liked").await;
        Ok(())
    }

    /// Whether `uri` is saved, as the library session knows it. This costs no
    /// quota. `None` when the session has no answer.
    async fn saved_natively(&self, uri: &str) -> Option<bool> {
        self.saved.has(uri, |list| self.saved_list(list)).await
    }

    async fn saved_list(&self, list: &'static str) -> anyhow::Result<Vec<String>> {
        let session = self.engine.session().await.ok_or_else(|| anyhow::anyhow!("library session not ready"))?;
        let items = tokio::time::timeout(Duration::from_secs(10), crate::native::collection_items_tried(&session, list, 1)).await??;
        Ok(items.into_iter().map(|(uri, _)| uri).collect())
    }

    async fn in_library(&self, uri: &str) -> bool {
        if let Some(saved) = self.saved_natively(uri).await {
            return saved;
        }
        match collection::in_library(&self.web, uri).await {
            Ok(saved) => saved,
            Err(_) => self.library.read().await.as_ref().is_some_and(|(_, items)| items.iter().any(|c| c.uri == uri)),
        }
    }

    /// Something else plays next: the queue asked for before is no longer true.
    async fn queue_changed(&self) {
        *self.queue.write().await = None;
    }

    /// What plays next. Spotify is asked now and then: songs of an answer that
    /// have been played are dropped from it here.
    async fn next_up(&self) -> anyhow::Result<crate::extras::Queue> {
        let state = self.engine.current().await;
        let now = state.track.as_ref().map(|t| t.uri.clone()).unwrap_or_default();
        let source = (self.engine.followed().await, state.context, state.shuffle, state.repeat);
        if let Some(kept) = self.queue.write().await.as_mut().filter(|kept| kept.source == source)
            && let Some(queue) = kept.moved_on(&now) {
                return Ok(queue);
            }
        let mut kept = crate::extras::KeptQueue::new(source, crate::extras::queue(&self.web).await?);
        // An answer can lag a song behind right after a change.
        let queue = kept.moved_on(&now).unwrap_or_else(|| kept.queue.clone());
        *self.queue.write().await = Some(kept);
        Ok(queue)
    }

    async fn refresh_index_if_stale(&self) {
        let fresh = self.indexed_at.read().await.is_some_and(|at| at.elapsed() < Duration::from_secs(300));
        if !fresh {
            self.refresh_index().await;
        }
    }

    async fn refresh_index(&self) {
        *self.indexed_at.write().await = Some(Instant::now());
        let me = match self.me().await {
            Ok(me) => me,
            Err(e) => return tracing::warn!("playlist index: {e:#}"),
        };
        let Err(e) = self.index.refresh(&self.web, &me).await else { return };
        match self.engine.session_or_wait(Duration::from_secs(15)).await {
            Some(session) => {
                let owned: Vec<collection::PlaylistOption> = crate::native::rootlist(&session)
                    .await
                    .into_iter()
                    .filter(|r| r.owner == me.id && !r.name.is_empty())
                    .map(|r| collection::PlaylistOption {
                        id: r.uri.rsplit(':').next().unwrap_or_default().to_owned(),
                        uri: r.uri,
                        name: r.name,
                        image: r.image,
                        total: 0,
                    })
                    .collect();
                tracing::info!("playlist index via library session: {} editable playlists", owned.len());
                self.index.set_options(owned).await;
            }
            None => tracing::warn!("playlist index: {e:#}"),
        }
    }

    async fn me(&self) -> anyhow::Result<Me> {
        if let Some(me) = self.me.read().await.clone() {
            return Ok(me);
        }
        let _turn = self.me_turn.lock().await;
        if let Some(me) = self.me.read().await.clone() {
            return Ok(me);
        }
        let saved = crate::config::Config::data_dir().join("me.json");
        let me = match home::me(&self.web).await {
            Ok(me) => {
                if let Ok(raw) = serde_json::to_vec(&me) {
                    let _ = std::fs::write(&saved, raw);
                }
                me
            }
            Err(web_err) => {
                let cached = std::fs::read(&saved).ok().and_then(|raw| serde_json::from_slice::<Me>(&raw).ok());
                match cached {
                    Some(me) => me,
                    None => match self.engine.session_or_wait(Duration::from_secs(10)).await {
                        Some(session) => crate::extras::native_me(&session).await.map_err(|e| web_err.context(e))?,
                        None => return Err(web_err),
                    },
                }
            }
        };
        *self.me.write().await = Some(me.clone());
        Ok(me)
    }
}

pub struct ApiError(anyhow::Error);

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let message = format!("{:#}", self.0);
        let status = if message.contains("not logged in") {
            StatusCode::UNAUTHORIZED
        } else if message.contains("rate limited") {
            StatusCode::TOO_MANY_REQUESTS
        } else if message.starts_with("invalid") {
            StatusCode::BAD_REQUEST
        } else {
            StatusCode::INTERNAL_SERVER_ERROR
        };
        (status, Json(json!({ "error": message }))).into_response()
    }
}

impl<E: Into<anyhow::Error>> From<E> for ApiError {
    fn from(e: E) -> Self {
        Self(e.into())
    }
}

type ApiResult<T> = Result<Json<T>, ApiError>;

pub fn router(state: Arc<AppState>) -> Router {
    Router::new()
        .route("/health", get(|| async { Json(json!({ "status": "ok" })) }))
        .route("/auth/status", get(auth_status))
        .route("/auth/login", post(auth_login))
        .route("/auth/logout", post(auth_logout))
        .route("/auth/library", post(auth_library))
        .route("/plugin/spotify", get(plugin_spotify))
        .route("/plugin/audio", post(plugin_audio))
        .route("/plugin/playlist-add", post(plugin_playlist_add))
        .route("/local/settings", get(local_settings).post(local_save))
        .route("/local/rescan", post(local_rescan))
        .route("/local/stream/{token}", get(local_stream))
        .route("/local/art/{token}", get(local_art))
        .route("/local/saved", post(local_saved))
        .route("/local/play", post(local_play))
        .route("/local/lyrics", post(local_lyrics))
        .route("/playlist/{id}/local", post(playlist_local))
        .route("/me", get(me))
        .route("/home", get(home_feed))
        .route("/library", get(library))
        .route("/artist/{id}", get(artist))
        .route("/collection/{kind}/{id}", get(collection_page))
        .route("/artist-page/{id}", get(artist_page))
        .route("/follow/{id}", post(follow))
        .route("/track/{id}", get(track_info))
        .route("/player/queue", post(player_queue))
        .route("/saved/{id}", get(saved).post(update_saved))
        .route("/added", get(added))
        .route("/playlists/editable", get(editable_playlists))
        .route("/playlists", post(create_playlist))
        .route("/player", get(player_state))
        .route("/player/play", post(player_play))
        .route("/player/toggle", post(player_toggle))
        .route("/player/pause", post(player_pause))
        .route("/player/next", post(player_next))
        .route("/player/prev", post(player_prev))
        .route("/player/seek", post(player_seek))
        .route("/player/volume", post(player_volume))
        .route("/player/shuffle", post(player_shuffle))
        .route("/player/repeat", post(player_repeat))
        .route("/player/audio", post(player_audio))
        .route("/events", get(events))
        .route("/webplayer", get(webplayer_page))
        .route("/search", get(search))
        .route("/browse", get(browse))
        .route("/category/{key}", get(category))
        .route("/queue", get(queue))
        .route("/recent", get(recent))
        .route("/devices", get(devices))
        .route("/active-device", get(active_device))
        .route("/devices/transfer", post(transfer))
        .route("/lyrics/{id}", get(lyrics))
        .route("/friends", get(friends))
        .route("/profile/{user}", get(profile))
        .route("/show/{id}", get(show))
        .route("/episodes", get(episodes))
        .route("/whats-new", get(whats_new))
        .route("/playlist/{id}/edit", post(edit_playlist))
        .route("/playlist/{id}/delete", post(delete_playlist))
        .route("/library/save", post(save_to_library))
        .with_state(state)
}

async fn auth_status(State(st): Shared) -> Json<AuthStatus> {
    Json(AuthStatus {
        logged_in: st.auth.has_session().await,
        player_ready: st.engine.is_ready().await,
        player_error: st.engine.error().await,
        player_status: st.engine.status().await.into(),
        library_ready: st.engine.session().await.is_some(),
        library_connecting: st.engine.connecting.load(Ordering::SeqCst),
    })
}

#[derive(Deserialize)]
struct PluginQuery {
    path: String,
}

fn plugin_path_ok(path: &str) -> bool {
    path.starts_with("/v1/")
        && path.len() <= 512
        && !path.contains("..")
        && !path.contains("//")
        && path.bytes().all(|b| b.is_ascii_alphanumeric() || b"/_-.?=&,%:+".contains(&b))
}

#[derive(Deserialize)]
struct PluginAudioBody {
    plugin: String,
    action: String,
    #[serde(default)]
    value: f64,
    #[serde(default)]
    track: Option<crate::player::ExternalTrack>,
}

pub fn public_https(url: &str) -> bool {
    let Ok(parsed) = reqwest::Url::parse(url) else { return false };
    let Some(host) = parsed.host_str() else { return false };
    parsed.scheme() == "https"
        && parsed.username().is_empty()
        && parsed.password().is_none()
        && url.len() <= 2000
        && host.contains('.')
        && host.parse::<std::net::IpAddr>().is_err()
        && !host.trim_start_matches('[').starts_with(|c: char| c.is_ascii_digit() || c == ':')
        && !host.eq_ignore_ascii_case("localhost")
        && !host.to_ascii_lowercase().ends_with(".localhost")
        && !host.to_ascii_lowercase().ends_with(".local")
}

fn plugin_id_ok(id: &str) -> bool {
    (3..=40).contains(&id.len()) && id.bytes().all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
}

async fn plugin_audio(State(st): Shared, Json(b): Json<PluginAudioBody>) -> ApiResult<Value> {
    if !plugin_id_ok(&b.plugin) {
        return Err(anyhow::anyhow!("invalid plugin").into());
    }
    if b.action == "load" {
        let Some(mut track) = b.track else { return Err(anyhow::anyhow!("missing track").into()) };
        if !public_https(&track.url) {
            return Err(anyhow::anyhow!("audio must come from a public https address").into());
        }
        if !track.image.is_empty() && !public_https(&track.image) {
            track.image.clear();
        }
        let clip = |t: &mut String, n: usize| *t = t.chars().filter(|c| !c.is_control()).take(n).collect();
        clip(&mut track.title, 200);
        clip(&mut track.artist, 200);
        clip(&mut track.album, 200);
        clip(&mut track.id, 100);
        st.engine.load_plugin(&b.plugin, track).await?;
    } else {
        st.engine.external_command(&b.plugin, &b.action, b.value).await?;
    }
    Ok(Json(json!({ "ok": true })))
}

fn local_collection(st: &AppState) -> Collection {
    let tracks: Vec<collection::TrackRow> = st
        .local
        .tracks()
        .into_iter()
        .filter(|t| t.path.is_file())
        .map(|t| collection::TrackRow {
            id: String::new(),
            uri: t.uri,
            album_id: String::new(),
            name: t.title,
            artists: if t.artist.is_empty() { Vec::new() } else { vec![crate::models::ArtistRef { id: String::new(), name: t.artist }] },
            album: t.album,
            image: None,
            duration: collection::format_duration(t.duration_ms as u64),
            explicit: false,
            added: String::new(),
            added_by: String::new(),
            local_file: true,
        })
        .collect();
    let count = tracks.len();
    Collection {
        id: "files".into(),
        uri: "local:files".into(),
        context: "local".into(),
        kind: "local".into(),
        label: "Playlist".into(),
        title: "Local Files".into(),
        description: "Music files from the folders you chose in Settings.".into(),
        meta: format!("{count} {}", if count == 1 { "song" } else { "songs" }),
        show_album: true,
        show_art: true,
        tracks,
        ..Default::default()
    }
}

async fn local_settings(State(st): Shared) -> ApiResult<Value> {
    let settings = st.local.settings();
    Ok(Json(json!({ "enabled": settings.enabled, "folders": settings.folders, "count": st.local.tracks().len() })))
}

async fn rescan(st: &Arc<AppState>) -> usize {
    let local = st.local.clone();
    let count = tokio::task::spawn_blocking(move || local.scan()).await.unwrap_or(0);
    *st.library.write().await = None;
    count
}

async fn local_save(State(st): Shared, Json(b): Json<crate::local::Settings>) -> ApiResult<Value> {
    st.local.set_settings(b)?;
    let count = rescan(&st).await;
    Ok(Json(json!({ "ok": true, "count": count })))
}

async fn local_rescan(State(st): Shared) -> ApiResult<Value> {
    let count = rescan(&st).await;
    Ok(Json(json!({ "ok": true, "count": count })))
}

async fn local_art(State(st): Shared, Path(token): Path<String>) -> axum::response::Response {
    use axum::{http::StatusCode, response::IntoResponse};
    let found = tokio::task::spawn_blocking(move || st.local.art(&token)).await.ok().flatten();
    match found {
        Some((bytes, kind)) => ([("content-type", kind), ("cache-control", "no-store")], bytes).into_response(),
        None => StatusCode::NOT_FOUND.into_response(),
    }
}

#[derive(Deserialize)]
struct LocalSavedBody {
    uri: String,
    liked: Option<bool>,
}

async fn local_saved(State(st): Shared, Json(b): Json<LocalSavedBody>) -> ApiResult<SavedState> {
    if b.uri.len() > 700 || crate::local::parse_uri(&b.uri).is_none() {
        return Err(anyhow::anyhow!("not a local file").into());
    }
    if let Some(liked) = b.liked {
        st.save(&b.uri, liked).await?;
        st.forget_page("collection:liked").await;
        st.library_stale().await;
        return Ok(Json(SavedState { liked, playlists: Vec::new() }));
    }
    Ok(Json(SavedState { liked: st.saved_natively(&b.uri).await.unwrap_or(false), playlists: Vec::new() }))
}

async fn local_stream(State(st): Shared, Path(token): Path<String>, headers: axum::http::HeaderMap) -> axum::response::Response {
    use axum::{body::Body, http::StatusCode, response::IntoResponse};
    use tokio::io::{AsyncReadExt, AsyncSeekExt};
    let Some(path) = st.local.path_for_token(&token) else { return StatusCode::NOT_FOUND.into_response() };
    let Ok(mut file) = tokio::fs::File::open(&path).await else { return StatusCode::NOT_FOUND.into_response() };
    let Ok(meta) = file.metadata().await else { return StatusCode::NOT_FOUND.into_response() };
    let total = meta.len();
    let range = headers
        .get("range")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("bytes="))
        .and_then(|v| v.split(',').next())
        .and_then(|v| v.split_once('-'))
        .map(|(a, b)| {
            let start: u64 = a.parse().unwrap_or(0);
            let end: u64 = b.parse().unwrap_or(total.saturating_sub(1));
            (start, end.min(total.saturating_sub(1)))
        });
    let (start, end, status) = match range {
        Some((start, end)) if start <= end && start < total => (start, end, StatusCode::PARTIAL_CONTENT),
        Some(_) => return (StatusCode::RANGE_NOT_SATISFIABLE, [("content-range", format!("bytes */{total}"))]).into_response(),
        None => (0, total.saturating_sub(1), StatusCode::OK),
    };
    if file.seek(std::io::SeekFrom::Start(start)).await.is_err() {
        return StatusCode::INTERNAL_SERVER_ERROR.into_response();
    }
    let length = if total == 0 { 0 } else { end - start + 1 };
    let stream = tokio_util_stream(file.take(length));
    let mut response = axum::response::Response::new(Body::from_stream(stream));
    *response.status_mut() = status;
    let h = response.headers_mut();
    h.insert("content-type", crate::local::content_type(&path).parse().unwrap());
    h.insert("accept-ranges", "bytes".parse().unwrap());
    h.insert("content-length", length.to_string().parse().unwrap());
    h.insert("cache-control", "no-store".parse().unwrap());
    if status == StatusCode::PARTIAL_CONTENT {
        h.insert("content-range", format!("bytes {start}-{end}/{total}").parse().unwrap());
    }
    response
}

fn tokio_util_stream<R: tokio::io::AsyncRead + Send + Unpin + 'static>(reader: R) -> impl futures::Stream<Item = std::io::Result<Vec<u8>>> {
    futures::stream::unfold(reader, |mut reader| async move {
        use tokio::io::AsyncReadExt;
        let mut buf = vec![0u8; 64 * 1024];
        match reader.read(&mut buf).await {
            Ok(0) => None,
            Ok(n) => {
                buf.truncate(n);
                Some((Ok(buf), reader))
            }
            Err(e) => Some((Err(e), reader)),
        }
    })
}

#[derive(Deserialize)]
struct LocalPlayBody {
    uris: Vec<String>,
    index: usize,
    context: Option<String>,
}

/// A plan for a list with at least one file of this computer in it: Spotify's
/// player would skip that. Songs neither player has are left out.
async fn plan_of(st: &AppState, list: Vec<(String, String)>, start: Option<usize>, context: Option<String>) -> Option<Plan> {
    let mut files = false;
    let mut from = None;
    let mut items = Vec::with_capacity(list.len());
    for (i, (uri, name)) in list.into_iter().enumerate() {
        if start == Some(i) {
            from = Some(items.len());
        }
        let file = is_local(&uri) && st.local.matching(&uri).is_some();
        files |= file;
        if file || crate::ids::is_uri(&uri, &["track", "episode"]) {
            items.push(Item::new(uri, &name));
        }
    }
    if !files {
        return None;
    }
    let shuffled = st.engine.shuffles().await;
    Plan::new(items, if start.is_some() { Some(from?) } else { None }, shuffled, context)
}

/// The plan for a playlist or Liked Songs, when local files are in it.
async fn mixed(st: &AppState, context: &str, offset: Option<&str>) -> Option<Plan> {
    if !st.local.any() || st.engine.follows_other_device().await {
        return None;
    }
    let liked = context == "collection" || crate::ids::is_liked_uri(context);
    let key = if liked {
        "collection:liked".to_owned()
    } else {
        format!("playlist:{}", context.strip_prefix("spotify:playlist:")?)
    };
    let known = st.collections.read().await.get(&key).map(|(_, page)| page.tracks.iter().map(|t| (t.uri.clone(), t.name.clone())).collect::<Vec<_>>());
    let list = match known {
        Some(list) => list,
        None => {
            // Asked through the library session, which costs no quota.
            let session = st.engine.session().await?;
            let uris = async {
                match key.strip_prefix("playlist:") {
                    Some(id) => crate::native::playlist_contents(&session, id).await.map(|contents| contents.uris),
                    None => crate::native::collection_items(&session, "collection").await.map(|items| items.into_iter().map(|(uri, _)| uri).collect()),
                }
            };
            let uris: Vec<String> = tokio::time::timeout(Duration::from_secs(4), uris).await.ok()?.inspect_err(|e| tracing::warn!("songs of {context}: {e:#}")).ok()?;
            uris.into_iter().map(|uri| (uri, String::new())).collect()
        }
    };
    let start = match offset {
        Some(offset) => Some(list.iter().position(|(uri, _)| uri == offset)?),
        None => None,
    };
    plan_of(st, list, start, context.starts_with("spotify:").then(|| context.to_owned())).await
}

async fn local_play(State(st): Shared, Json(b): Json<LocalPlayBody>) -> ApiResult<Value> {
    if b.uris.len() > 10_000 {
        return Err(anyhow::anyhow!("too many songs").into());
    }
    let Some(start) = b.uris.get(b.index) else { return Err(anyhow::anyhow!("nothing to play").into()) };
    if st.local.present(start).is_none() {
        if st.local.matching(start).is_some() {
            let state = st.clone();
            tokio::spawn(async move {
                rescan(&state).await;
            });
            return Ok(Json(json!({ "handled": false, "missing": true })));
        }
        return Ok(Json(json!({ "handled": false })));
    }
    let context = b.context.filter(|c| crate::ids::is_uri(c, &["album", "playlist"]) || crate::ids::is_liked_uri(c));
    let names: std::collections::HashMap<String, String> =
        st.collections.read().await.values().flat_map(|(_, page)| page.tracks.iter().map(|t| (t.uri.clone(), t.name.clone()))).collect();
    let list = b.uris.iter().map(|uri| (uri.clone(), names.get(uri).cloned().unwrap_or_default())).collect();
    let Some(plan) = plan_of(&st, list, Some(b.index), context).await else {
        return Ok(Json(json!({ "handled": false })));
    };
    st.engine.play_plan(plan, true).await?;
    Ok(Json(json!({ "handled": true })))
}

#[derive(Deserialize)]
struct PlaylistLocalBody {
    uri: String,
    add: bool,
}

async fn playlist_local(State(st): Shared, Id(id): Id, Json(b): Json<PlaylistLocalBody>) -> ApiResult<Value> {
    if b.uri.len() > 700 || crate::local::parse_uri(&b.uri).is_none() {
        return Err(anyhow::anyhow!("not a local file").into());
    }
    let session = st.engine.session_or_wait(Duration::from_secs(20)).await.ok_or_else(|| anyhow::anyhow!("Spotify isn't connected yet"))?;
    crate::native::playlist_change(&session, &id, &b.uri, b.add).await?;
    st.forget_page(&format!("playlist:{id}")).await;
    Ok(Json(json!({ "ok": true })))
}

#[derive(Deserialize)]
struct PluginPlaylistBody {
    plugin: String,
    playlist: String,
    title: String,
    #[serde(default)]
    artist: String,
    #[serde(default)]
    album: String,
    #[serde(default)]
    duration_ms: u32,
}

async fn plugin_playlist_add(State(st): Shared, Json(b): Json<PluginPlaylistBody>) -> ApiResult<Value> {
    if !plugin_id_ok(&b.plugin) || !crate::ids::is_id(&b.playlist) {
        return Err(anyhow::anyhow!("invalid playlist").into());
    }
    let clip = |t: &str| t.chars().filter(|c| !c.is_control()).take(200).collect::<String>();
    let (title, artist, album) = (clip(&b.title), clip(&b.artist), clip(&b.album));
    if title.trim().is_empty() {
        return Err(anyhow::anyhow!("a song needs a title").into());
    }
    let uri = crate::local::local_uri(&artist, &album, &title, b.duration_ms.min(86_400_000));
    let session = st.engine.session_or_wait(Duration::from_secs(20)).await.ok_or_else(|| anyhow::anyhow!("Spotify isn't connected yet"))?;
    crate::native::playlist_change(&session, &b.playlist, &uri, true).await?;
    st.forget_page(&format!("playlist:{}", b.playlist)).await;
    Ok(Json(json!({ "ok": true, "uri": uri })))
}

async fn plugin_spotify(State(st): Shared, axum::extract::Query(q): axum::extract::Query<PluginQuery>) -> ApiResult<Value> {
    if !plugin_path_ok(&q.path) {
        return Err(anyhow::anyhow!("invalid plugin request").into());
    }
    let path = q.path.trim_start_matches("/v1");
    Ok(Json(st.web.get::<Value>(path).await?))
}

async fn auth_library(State(st): Shared) -> Json<Value> {
    if st.auth.has_session().await {
        tokio::spawn(async move {
            if let Err(e) = st.engine.start_session(&st.config.spotify.redirect_uri, true).await {
                tracing::warn!("library session: {e:#}");
            }
        });
    }
    Json(json!({ "started": true }))
}

async fn auth_login(State(st): Shared) -> Json<Value> {
    tokio::spawn(st.clone().boot(true));
    Json(json!({ "started": true }))
}

async fn auth_logout(State(st): Shared) -> Json<Value> {
    st.engine.shutdown().await;
    st.auth.logout().await;
    *st.me.write().await = None;
    *st.home.write().await = None;
    *st.library.write().await = None;
    st.collections.write().await.clear();
    crate::pages::clear().await;
    st.searches.write().await.clear();
    *st.releases.write().await = None;
    st.saved.clear().await;
    st.artists.clear().await;
    st.queue_changed().await;
    collection::forget_tracks().await;
    st.index.forget().await;
    for name in ["me", "home", "library"] {
        let _ = std::fs::remove_file(disk_path(name));
    }
    tracing::info!("logged out");
    Json(json!({ "ok": true }))
}

async fn me(State(st): Shared) -> ApiResult<Me> {
    Ok(Json(st.me().await?))
}

async fn home_feed(State(st): Shared) -> ApiResult<Home> {
    let cached = st.home.read().await.clone();
    if let Some((at, home)) = cached {
        if at.elapsed() >= CACHE_TTL && st.begin_refresh("home") {
            let state = st.clone();
            tokio::spawn(async move {
                let _ = build_home(&state).await;
                state.end_refresh("home");
            });
        }
        return Ok(Json(home));
    }
    Ok(Json(build_home(&st).await?))
}

async fn build_home(st: &Arc<AppState>) -> anyhow::Result<Home> {
    let me = st.me().await?;
    let session = st.engine.session_or_wait(Duration::from_secs(5)).await;
    let complete = session.is_some();
    let home = home::home(&st.web, &me, session).await;
    if complete && !home.shortcuts.is_empty() {
        disk_save("home", &home);
        *st.home.write().await = Some((Instant::now(), home.clone()));
    }
    Ok(home)
}

async fn library(State(st): Shared) -> ApiResult<Vec<Card>> {
    let cached = st.library.read().await.clone();
    if let Some((at, items)) = cached {
        if at.elapsed() >= CACHE_TTL && st.begin_refresh("library") {
            let state = st.clone();
            tokio::spawn(async move {
                let _ = build_library(&state).await;
                state.end_refresh("library");
            });
        }
        return Ok(Json(with_local(&st, items)));
    }
    Ok(Json(with_local(&st, build_library(&st).await?)))
}

fn with_local(st: &AppState, mut items: Vec<Card>) -> Vec<Card> {
    let count = st.local.tracks().len();
    if count > 0 {
        let at = items.iter().position(|c| c.kind == "collection").map(|i| i + 1).unwrap_or(0);
        items.insert(
            at,
            Card {
                id: "files".into(),
                uri: "local:files".into(),
                kind: "local".into(),
                title: "Local Files".into(),
                subtitle: format!("Playlist • {count} {}", if count == 1 { "song" } else { "songs" }),
                image: None,
                pinned: true,
            },
        );
    }
    items
}

async fn build_library(st: &Arc<AppState>) -> anyhow::Result<Vec<Card>> {
    let started = Instant::now();
    let _turn = st.library_turn.lock().await;
    if let Some((at, items)) = st.library.read().await.as_ref()
        && *at >= started {
            return Ok(items.clone());
        }
    let me = st.me().await?;
    let session = st.engine.session_or_wait(Duration::from_secs(10)).await;
    let complete = session.is_some();
    let (recents, pins, episodes, root) = match session.clone() {
        Some(session) => {
            let (recents, pins, episodes, root) = tokio::join!(
                crate::native::recently_played(&session),
                crate::native::pins(&session),
                st.web.get::<Value>("/me/episodes?limit=1"),
                crate::native::rootlist(&session),
            );
            let count = match episodes.ok().and_then(|v| v.get("total").and_then(Value::as_u64)) {
                Some(count) => count,
                None => crate::native::collection_set(&session, "listenlater").await.len() as u64,
            };
            (recents, pins, count, root)
        }
        None => (Default::default(), Vec::new(), 0, Vec::new()),
    };
    let items: Vec<Card> = home::library(&st.web, session.as_ref(), &me, recents, pins, episodes, root)
        .await
        .into_iter()
        .map(Card::retag)
        .collect();
    if complete && !items.is_empty() {
        disk_save("library", &items);
        *st.library.write().await = Some((Instant::now(), items.clone()));
    }
    Ok(items)
}

async fn artist(State(st): Shared, Id(id): Id) -> ApiResult<ArtistInfo> {
    let artist_uri = format!("spotify:artist:{id}");
    let (artist, following) = tokio::join!(artist_card(&st, &id), st.in_library(&artist_uri));
    Ok(Json(ArtistInfo { following, ..artist? }))
}

/// The artist of a song. One seen lately is not asked for again.
async fn artist_card(st: &AppState, id: &str) -> anyhow::Result<ArtistInfo> {
    let seen = st.artists.get(id).await;
    if let Some((artist, true)) = seen {
        return Ok(artist);
    }
    let artist = match st.web.get::<Value>(&format!("/artists/{id}")).await {
        Ok(artist) => artist,
        Err(e) => return seen.map(|(artist, _)| artist).ok_or(e),
    };
    let artist = ArtistInfo {
        id: id.to_owned(),
        uri: s(&artist, "uri"),
        name: s(&artist, "name"),
        image: image(&artist, 300),
        followers: artist.pointer("/followers/total").and_then(Value::as_u64),
        genres: artist
            .get("genres")
            .and_then(Value::as_array)
            .map(|g| g.iter().filter_map(|x| x.as_str().map(str::to_owned)).collect())
            .unwrap_or_default(),
        following: false,
    };
    st.artists.put(artist.clone()).await;
    Ok(artist)
}

#[derive(Deserialize)]
struct PageQuery {
    /// Waits for what Spotify says now, rather than for what was seen last.
    #[serde(default)]
    fresh: bool,
}

/// How long a loaded list counts as current.
const PAGE_TTL: Duration = Duration::from_secs(120);

fn page_key(kind: &str, id: &str) -> Option<String> {
    (crate::ids::is_id(id) && matches!(kind, "playlist" | "album" | "collection")).then(|| format!("{kind}:{id}"))
}

/// The list as it was last seen, marked when Spotify is to be asked again.
async fn seen_collection(st: &AppState, kind: &str, id: &str) -> Option<Collection> {
    let key = page_key(kind, id)?;
    if let Some((at, page)) = st.collections.read().await.get(&key) {
        return Some(Collection { stale: at.elapsed() >= PAGE_TTL, ..page.clone() });
    }
    let me = st.me().await.ok()?;
    let kept = crate::pages::read(&key, &me.id).await?;
    Some(Collection { stale: true, ..kept.page })
}

async fn collection_page(State(st): Shared, Path((kind, id)): Path<(String, String)>, Query(q): Query<PageQuery>) -> ApiResult<Collection> {
    if st.local.stale() {
        let state = st.clone();
        tokio::spawn(async move {
            rescan(&state).await;
        });
    }
    let seen = if q.fresh { None } else { seen_collection(&st, &kind, &id).await };
    let mut page = match seen {
        Some(page) => page,
        None => load_collection(&st, &kind, &id).await?,
    };
    let origin = format!("http://{}:{}", st.config.api.host, st.config.api.port);
    for t in page.tracks.iter_mut().filter(|t| t.uri.starts_with("spotify:local:")) {
        let found = st.local.present(&t.uri);
        t.image = found.as_ref().and_then(|track| track.art_path()).map(|path| format!("{origin}{path}"));
        t.local_file = found.is_some();
    }
    Ok(Json(page))
}

async fn load_collection(st: &AppState, kind: &str, id: &str) -> anyhow::Result<Collection> {
    if kind == "local" {
        return Ok(local_collection(st));
    }
    let Some(key) = page_key(kind, id) else { anyhow::bail!("invalid collection") };
    let current = async || st.collections.read().await.get(&key).filter(|(at, _)| at.elapsed() < PAGE_TTL).map(|(_, page)| page.clone());
    if let Some(page) = current().await {
        return Ok(page);
    }
    let turn = st.loading.lock().map(|mut loading| loading.entry(key.clone()).or_default().clone()).unwrap_or_default();
    let _turn = turn.lock().await;
    if let Some(page) = current().await {
        return Ok(page);
    }
    let me = st.me().await?;
    let session = st.engine.session().await;
    // Whether anything changed since the list was last read costs one request
    // of the library session, and none of the Web API quota.
    let mut revision = String::new();
    if kind == "playlist"
        && let Some(session) = &session
        && let Ok(Ok(contents)) = tokio::time::timeout(Duration::from_secs(4), crate::native::playlist_contents(session, id)).await {
            revision = contents.revision;
        }
    if kind != "collection"
        && let Some(kept) = crate::pages::read(&key, &me.id).await
        && kept.age() < Duration::from_secs(12 * 3600)
        && (kind == "album" || !revision.is_empty() && kept.revision == revision) {
            st.collections.write().await.insert(key, (Instant::now(), kept.page.clone()));
            return Ok(kept.page);
        }
    let page = match kind {
        "playlist" => match collection::playlist(&st.web, &me, id).await {
            Ok(page) => page,
            Err(web_err) => match st.engine.session().await {
                Some(session) => collection::playlist_native(&session, &me, id)
                    .await
                    .inspect_err(|e| tracing::warn!("playlist {id} via web: {web_err:#}; native: {e:#}"))?,
                None => return Err(web_err),
            },
        },
        "album" => {
            let mut page = collection::album(&st.web, id).await?;
            if let (Some(session), false) = (st.engine.session().await, page.owner_id.is_empty()) {
                page.more = crate::artist::releases(&session, &page.owner_id, 6)
                    .await
                    .into_iter()
                    .filter(|r| r.card.id != id)
                    .map(|r| r.card)
                    .take(10)
                    .collect();
            }
            page
        }
        _ => liked_songs(st, &me, session.as_ref()).await?,
    };
    if !page.partial {
        let mut cache = st.collections.write().await;
        cache.retain(|_, (at, _)| at.elapsed() < Duration::from_secs(600));
        if cache.len() >= 24
            && let Some(oldest) = cache.iter().min_by_key(|(_, (at, _))| *at).map(|(k, _)| k.clone()) {
                cache.remove(&oldest);
            }
        cache.insert(key.clone(), (Instant::now(), page.clone()));
        drop(cache);
        crate::pages::write(&key, &me.id, revision, page.clone()).await;
    }
    Ok(page)
}

/// Liked Songs: through the library session, which costs no quota and looks
/// up only songs that are new, or else through the Web API.
async fn liked_songs(st: &AppState, me: &Me, session: Option<&librespot::core::session::Session>) -> anyhow::Result<Collection> {
    if let Some(session) = session {
        match collection::liked_native(session, me, false).await {
            Ok(page) if !page.partial => return Ok(page),
            Ok(_) => tracing::info!("some liked songs are missing, asking the Web API"),
            Err(e) => tracing::warn!("liked songs via library session: {e:#}"),
        }
    }
    let web_err = match collection::liked(&st.web, me).await {
        Ok(mut page) => {
            // The Web API leaves local files out.
            if let Some(session) = session {
                let missing: Vec<collection::TrackRow> = crate::native::collection_set(session, "collection")
                    .await
                    .iter()
                    .filter(|uri| uri.starts_with("spotify:local:") && !page.tracks.iter().any(|t| &t.uri == *uri))
                    .filter_map(|uri| collection::local_row(uri))
                    .collect();
                page.tracks.splice(0..0, missing);
            }
            return Ok(page);
        }
        Err(e) => e,
    };
    match session {
        Some(session) => collection::liked_native(session, me, true).await.inspect_err(|e| tracing::warn!("liked via web: {web_err:#}; native: {e:#}")),
        None => Err(web_err),
    }
}

async fn saved(State(st): Shared, Id(id): Id) -> ApiResult<SavedState> {
    let liked = match st.saved_natively(&format!("spotify:track:{id}")).await {
        Some(liked) => liked,
        None => collection::is_liked(&st.web, &id).await.unwrap_or(false),
    };
    Ok(Json(SavedState { liked, playlists: st.index.containing(&id).await }))
}

#[derive(Serialize)]
struct Added {
    /// The addresses of the songs in Liked Songs.
    liked: Vec<String>,
    /// The ids of the songs in the user's own playlists.
    listed: Vec<String>,
}

/// What the user has added, to mark it in any list. It costs no quota: both
/// parts are kept here for other uses already.
async fn added(State(st): Shared) -> ApiResult<Added> {
    let liked = st.saved.songs(|list| st.saved_list(list)).await.ok_or_else(|| anyhow::anyhow!("library session not ready"))?;
    Ok(Json(Added { liked, listed: st.index.songs().await.into_iter().collect() }))
}

#[derive(Deserialize)]
struct SavedBody {
    liked: Option<bool>,
    #[serde(default)]
    add: Vec<String>,
    #[serde(default)]
    remove: Vec<String>,
}

async fn update_saved(State(st): Shared, Id(id): Id, Json(b): Json<SavedBody>) -> ApiResult<SavedState> {
    if let Some(liked) = b.liked {
        st.save(&format!("spotify:track:{id}"), liked).await?;
        st.forget_page("collection:liked").await;
        st.library_stale().await;
    }
    let changes = b
        .add
        .iter()
        .map(|p| (p, true))
        .chain(b.remove.iter().map(|p| (p, false)))
        .filter(|(p, _)| crate::ids::is_id(p));
    let session = st.engine.session().await;
    let mut failed = None;
    for (playlist, present) in changes {
        if let Err(e) = collection::set_in_playlist(&st.web, session.as_ref(), &st.index, playlist, &id, present).await {
            tracing::warn!("playlist {playlist}: {e:#}");
            failed = Some(e);
        }
        st.forget_page(&format!("playlist:{playlist}")).await;
        st.library_stale().await;
    }
    if let Some(e) = failed {
        return Err(e.into());
    }
    let Json(mut state) = saved(State(st), Id(id)).await?;
    if let Some(liked) = b.liked {
        state.liked = liked;
    }
    Ok(Json(state))
}

async fn editable_playlists(State(st): Shared) -> ApiResult<Vec<PlaylistOption>> {
    let options = st.index.options().await;
    if options.is_empty() {
        st.refresh_index().await;
        return Ok(Json(st.index.options().await));
    }
    let state = st.clone();
    tokio::spawn(async move { state.refresh_index_if_stale().await });
    Ok(Json(options))
}

#[derive(Deserialize)]
struct CreateBody {
    name: String,
    track: Option<String>,
}

async fn create_playlist(State(st): Shared, Json(b): Json<CreateBody>) -> ApiResult<PlaylistOption> {
    let name = b.name.trim();
    if name.is_empty() || name.chars().count() > 100 || b.track.as_deref().is_some_and(|t| !crate::ids::is_id(t)) {
        return Err(anyhow::anyhow!("invalid playlist").into());
    }
    let me = st.me().await?;
    let mut option = collection::create_playlist(&st.web, &me, name).await?;
    st.index.insert_playlist(option.clone()).await;
    if let Some(track) = b.track {
        let session = st.engine.session().await;
        collection::set_in_playlist(&st.web, session.as_ref(), &st.index, &option.id, &track, true).await?;
        option.total = 1;
    }
    *st.library.write().await = None;
    Ok(Json(option))
}

async fn artist_page(State(st): Shared, Id(id): Id) -> ApiResult<crate::artist::ArtistPage> {
    let session = st.engine.session().await;
    let uri = format!("spotify:artist:{id}");
    let (page, following) = tokio::join!(crate::artist::page(&st.web, session, &id), st.in_library(&uri));
    let mut page = page?;
    page.following = following;
    if let Some(session) = st.engine.session().await
        && let Some((listeners, verified)) = crate::native::artist_stats(&session, &id).await {
            page.listeners = listeners;
            page.verified = verified;
        }
    Ok(Json(page))
}

#[derive(Deserialize)]
struct FollowBody {
    follow: bool,
}

async fn follow(State(st): Shared, Id(id): Id, Json(b): Json<FollowBody>) -> ApiResult<Value> {
    st.save(&format!("spotify:artist:{id}"), b.follow).await?;
    *st.library.write().await = None;
    Ok(Json(json!({ "following": b.follow })))
}

async fn track_info(State(st): Shared, Id(id): Id) -> ApiResult<crate::artist::TrackInfo> {
    Ok(Json(crate::artist::track_info(&st.web, &id).await?))
}

#[derive(Deserialize)]
struct QueueBody {
    uri: String,
}

#[derive(Deserialize)]
struct SearchQuery {
    q: String,
    #[serde(default)]
    filter: String,
}

async fn search(State(st): Shared, axum::extract::Query(q): axum::extract::Query<SearchQuery>) -> ApiResult<crate::search::SearchResults> {
    let query = q.q.trim().chars().take(200).collect::<String>();
    if query.is_empty() {
        return Err(anyhow::anyhow!("empty query").into());
    }
    let key = format!("{}|{}", q.filter, query.to_lowercase());
    if let Some((at, hit)) = st.searches.read().await.get(&key)
        && at.elapsed() < Duration::from_secs(120) {
            return Ok(Json(hit.clone()));
        }
    let results = crate::search::search(&st.web, &query, &q.filter).await?;
    let mut cache = st.searches.write().await;
    if cache.len() > 40 {
        cache.retain(|_, (at, _)| at.elapsed() < Duration::from_secs(120));
    }
    cache.insert(key, (Instant::now(), results.clone()));
    Ok(Json(results))
}

async fn browse(State(st): Shared) -> Json<Vec<crate::search::Tile>> {
    if let Some((at, tiles)) = st.tiles.read().await.as_ref()
        && at.elapsed() < Duration::from_secs(12 * 3600) {
            return Json(tiles.clone());
        }
    let mut tiles = crate::search::tiles(&st.web).await;
    if let Ok(Json(cards)) = library(State(st.clone())).await {
        let cover = cards.iter().find(|c| c.subtitle.contains("Made for")).and_then(|c| c.image.clone());
        if let Some(tile) = tiles.iter_mut().find(|t| t.key == "made-for-you") {
            tile.image = cover;
        }
    }
    if tiles.iter().any(|t| t.image.is_some()) {
        *st.tiles.write().await = Some((Instant::now(), tiles.clone()));
    }
    Json(tiles)
}

async fn category(State(st): Shared, Path(key): Path<String>) -> ApiResult<crate::search::Category> {
    let made_for = if key == "made-for-you" {
        library(State(st.clone()))
            .await
            .map(|Json(cards)| cards.into_iter().filter(|c| c.subtitle.contains("Made for") || c.subtitle.ends_with("Spotify")).collect())
            .unwrap_or_default()
    } else {
        Vec::new()
    };
    Ok(Json(crate::search::category(&st.web, &key, made_for).await?))
}

/// The queue of a mixed list, which neither player knows in full.
async fn planned_queue(st: &AppState) -> Option<crate::extras::Queue> {
    let (now, next) = st.engine.upcoming(crate::plan::SHOWN)?;
    let origin = format!("http://{}:{}", st.config.api.host, st.config.api.port);
    let mut rows: std::collections::HashMap<String, collection::TrackRow> = Default::default();
    let wanted: std::collections::HashSet<&String> = next.iter().chain([&now]).collect();
    for (_, page) in st.collections.read().await.values() {
        for t in page.tracks.iter().filter(|t| wanted.contains(&t.uri)) {
            rows.entry(t.uri.clone()).or_insert_with(|| t.clone());
        }
    }
    let row = |uri: &String| {
        let file = is_local(uri).then(|| st.local.present(uri)).flatten();
        let mut row = rows.get(uri).cloned().or_else(|| collection::local_row(uri))?;
        if let Some(file) = file {
            row.image = file.art_path().map(|path| format!("{origin}{path}"));
            row.local_file = true;
        }
        Some(row)
    };
    let known = next.iter().all(|uri| is_local(uri) || rows.contains_key(uri));
    known.then(|| crate::extras::Queue { now: row(&now), next: next.iter().filter_map(row).collect() })
}

async fn queue(State(st): Shared) -> ApiResult<crate::extras::Queue> {
    if let Some(queue) = planned_queue(&st).await {
        return Ok(Json(queue));
    }
    let live = st.next_up().await;
    if let Ok(queue) = &live
        && queue.now.is_some() {
            return Ok(Json(live?));
        }
    let Some((Some(context), uri)) = st.engine.staged() else { return Ok(Json(live?)) };
    let (kind, id) = if context.ends_with(":collection") {
        ("collection", "liked".to_owned())
    } else {
        let mut parts = context.splitn(3, ':').skip(1);
        (parts.next().unwrap_or_default(), parts.next().unwrap_or_default().to_owned())
    };
    let Ok(page) = load_collection(&st, kind, &id).await else {
        return Ok(Json(crate::extras::Queue { now: None, next: Vec::new() }));
    };
    let tracks = page.tracks;
    let at = tracks.iter().position(|t| t.uri == uri);
    let now = at.and_then(|i| tracks.get(i).cloned());
    let next = at.map(|i| tracks.iter().skip(i + 1).take(30).cloned().collect()).unwrap_or_default();
    Ok(Json(crate::extras::Queue { now, next }))
}

async fn active_device(State(st): Shared) -> ApiResult<Value> {
    if let Some(name) = st.engine.followed().await {
        return Ok(Json(json!({ "elsewhere": name })));
    }
    let own = st.engine.device().await.unwrap_or_default();
    let list = crate::extras::devices(&st.web).await?;
    let other = list.iter().find(|d| d.active && d.id != own);
    st.engine.set_remote(other.map(|d| d.id.clone())).await;
    if let Some(other) = other {
        st.engine.name_followed(&other.id, &other.name);
    }
    Ok(Json(json!({ "elsewhere": other.map(|d| d.name.clone()).unwrap_or_default() })))
}

async fn recent(State(st): Shared) -> ApiResult<Vec<crate::collection::TrackRow>> {
    match crate::extras::recent(&st.web).await {
        Ok(list) => Ok(Json(list)),
        Err(e) => {
            let local = crate::player::read_history();
            if local.is_empty() {
                return Err(e.into());
            }
            Ok(Json(
                local
                    .into_iter()
                    .map(|t| crate::collection::TrackRow {
                        id: t.id,
                        uri: t.uri,
                        album_id: String::new(),
                        name: t.name,
                        artists: t.artists,
                        album: t.album,
                        image: t.image_small,
                        duration: crate::collection::format_duration(t.duration_ms as u64),
                        explicit: t.explicit,
                        added: String::new(),
                        added_by: String::new(),
                        local_file: false,
                    })
                    .collect(),
            ))
        }
    }
}

async fn devices(State(st): Shared) -> ApiResult<Vec<crate::extras::Device>> {
    let own = st.engine.device().await.unwrap_or_default();
    let mut list = crate::extras::devices(&st.web).await?;
    for device in list.iter_mut() {
        device.current = device.id == own;
    }
    if !list.iter().any(|d| d.active)
        && let Some(device) = list.iter_mut().find(|d| d.current) {
            device.active = true;
        }
    list.sort_by_key(|d| (!d.active, !d.current));
    Ok(Json(list))
}

#[derive(Deserialize)]
struct TransferBody {
    id: String,
    #[serde(default)]
    play: bool,
}

async fn transfer(State(st): Shared, Json(b): Json<TransferBody>) -> ApiResult<Value> {
    if !crate::ids::is_id(&b.id) {
        return Err(anyhow::anyhow!("invalid device").into());
    }
    crate::extras::transfer(&st.web, &b.id, b.play).await?;
    let own = st.engine.device().await.unwrap_or_default();
    if b.id != own {
        st.engine.hand_over().await;
    }
    st.engine.set_remote((b.id != own).then(|| b.id.clone())).await;
    st.queue_changed().await;
    Ok(Json(json!({ "ok": true })))
}

/// The words of a Spotify song, without lines when nobody has any. An error
/// means that this could not be found out.
async fn lyrics(State(st): Shared, Id(id): Id) -> ApiResult<crate::extras::Lyrics> {
    if let Some((_, words)) = st.shown_words.lock().await.iter().find(|(song, _)| *song == id) {
        return Ok(Json(words.clone()));
    }
    let of_spotify = match st.engine.session_or_wait(Duration::from_secs(6)).await {
        Some(session) => crate::extras::lyrics(&session, &id).await,
        None => Err(anyhow::anyhow!("library session not ready")),
    };
    let found = match of_spotify {
        Ok(Some(words)) => Some(words),
        other => {
            let failed = other.err();
            if let Some(e) = &failed {
                tracing::warn!("lyrics of {id}: {e:#}");
            }
            let song = st.engine.current().await.track.filter(|track| track.id == id);
            let elsewhere = match &song {
                Some(song) => st.words.find_spotify(song).await.inspect_err(|e| tracing::warn!("lyrics from LRCLIB: {e:#}")),
                None => Ok(None),
            };
            match (elsewhere, failed) {
                (Ok(Some(words)), _) => Some(words),
                (Ok(None), None) => None,
                (Err(e), _) | (_, Some(e)) => return Err(e.into()),
            }
        }
    };
    let Some(words) = found else {
        return Ok(Json(crate::extras::Lyrics { synced: false, lines: Vec::new(), background: String::new(), provider: String::new() }));
    };
    let mut shown = st.shown_words.lock().await;
    if shown.len() >= 100 {
        shown.pop_front();
    }
    shown.push_back((id, words.clone()));
    Ok(Json(words))
}

#[derive(Deserialize)]
struct LocalLyricsBody {
    uri: String,
}

/// The words of a local file: its own, or else those LRCLIB has for it.
async fn local_lyrics(State(st): Shared, Json(b): Json<LocalLyricsBody>) -> ApiResult<crate::extras::Lyrics> {
    let track = (b.uri.len() <= 700).then(|| st.local.present(&b.uri)).flatten().ok_or_else(|| anyhow::anyhow!("not a local file"))?;
    let path = track.path.clone();
    if let Some(words) = tokio::task::spawn_blocking(move || crate::words::own(&path)).await.ok().flatten() {
        return Ok(Json(words));
    }
    let words = st.words.find(&track).await.inspect_err(|e| tracing::warn!("lyrics from LRCLIB: {e:#}"))?;
    Ok(Json(words.unwrap_or_else(|| crate::extras::Lyrics { synced: false, lines: Vec::new(), background: String::new(), provider: String::new() })))
}

async fn friends(State(st): Shared) -> ApiResult<Vec<crate::extras::Friend>> {
    let session = st.engine.session().await.ok_or_else(|| anyhow::anyhow!("library session not ready"))?;
    Ok(Json(crate::extras::friends(&session).await?))
}

async fn profile(State(st): Shared, User(user): User) -> ApiResult<crate::extras::Profile> {
    let me = st.me().await?;
    let session = st.engine.session().await;
    Ok(Json(crate::extras::profile(&st.web, session.as_ref(), &me, &user).await?))
}

async fn show(State(st): Shared, Id(id): Id) -> ApiResult<crate::extras::ShowPage> {
    let uri = format!("spotify:show:{id}");
    let (page, saved) = tokio::join!(crate::extras::show(&st.web, &id), st.in_library(&uri));
    let mut page = page?;
    page.saved = saved;
    if page.publisher.is_empty()
        && let Some(session) = st.engine.session().await {
            page.publisher = crate::native::show_publisher(&session, &id).await.unwrap_or_default();
        }
    Ok(Json(page))
}

async fn whats_new(State(st): Shared) -> ApiResult<Vec<home::Release>> {
    if let Some((at, list)) = st.releases.read().await.as_ref()
        && at.elapsed() < Duration::from_secs(1800) {
            return Ok(Json(list.clone()));
        }
    let session = st.engine.session_or_wait(Duration::from_secs(10)).await;
    let list = home::whats_new(&st.web, session).await;
    if !list.is_empty() {
        *st.releases.write().await = Some((Instant::now(), list.clone()));
    }
    Ok(Json(list))
}

async fn episodes(State(st): Shared) -> ApiResult<crate::extras::ShowPage> {
    Ok(Json(crate::extras::saved_episodes(&st.web).await?))
}

#[derive(Deserialize)]
struct EditBody {
    name: String,
    #[serde(default)]
    description: String,
}

async fn edit_playlist(State(st): Shared, Id(id): Id, Json(b): Json<EditBody>) -> ApiResult<Value> {
    let name = b.name.trim();
    if name.is_empty() || name.chars().count() > 100 || b.description.chars().count() > 300 {
        return Err(anyhow::anyhow!("invalid playlist details").into());
    }
    crate::extras::edit_playlist(&st.web, &id, name, b.description.trim()).await?;
    st.forget_page(&format!("playlist:{id}")).await;
    *st.library.write().await = None;
    Ok(Json(json!({ "ok": true })))
}

async fn delete_playlist(State(st): Shared, Id(id): Id) -> ApiResult<Value> {
    if let Err(web_err) = crate::extras::unfollow_playlist(&st.web, &id).await {
        let Some(session) = st.engine.session().await else { return Err(web_err.into()) };
        crate::native::rootlist_remove(&session, &format!("spotify:playlist:{id}"))
            .await
            .inspect_err(|e| tracing::warn!("delete playlist {id} via web: {web_err:#}; native: {e:#}"))?;
    }
    st.index.remove_playlist(&id).await;
    st.forget_page(&format!("playlist:{id}")).await;
    let removed = format!("spotify:playlist:{id}");
    let mut library = st.library.write().await;
    if let Some((_, items)) = library.as_mut() {
        items.retain(|c| c.uri != removed);
        disk_save("library", &*items);
    }
    drop(library);
    Ok(Json(json!({ "ok": true })))
}

#[derive(Deserialize)]
struct SaveBody {
    uri: String,
    saved: bool,
}

async fn save_to_library(State(st): Shared, Json(b): Json<SaveBody>) -> ApiResult<Value> {
    if !crate::ids::is_uri(&b.uri, &["album", "playlist", "show", "episode", "artist", "track"]) {
        return Err(anyhow::anyhow!("invalid uri").into());
    }
    st.save(&b.uri, b.saved).await?;
    *st.library.write().await = None;
    Ok(Json(json!({ "saved": b.saved })))
}

async fn webplayer_page() -> axum::response::Html<&'static str> {
    axum::response::Html(crate::webplayer::PAGE)
}

async fn player_queue(State(st): Shared, Json(b): Json<QueueBody>) -> ApiResult<Value> {
    let uris = if crate::ids::is_uri(&b.uri, &["track", "episode"]) {
        vec![b.uri]
    } else if crate::ids::is_uri(&b.uri, &["album", "playlist"]) {
        let mut parts = b.uri.splitn(3, ':').skip(1);
        let (kind, id) = (parts.next().unwrap_or_default(), parts.next().unwrap_or_default());
        load_collection(&st, kind, id).await?.tracks.into_iter().map(|t| t.uri).take(25).collect()
    } else if b.uri == "collection" {
        load_collection(&st, "collection", "liked").await?.tracks.into_iter().map(|t| t.uri).take(25).collect()
    } else {
        return Err(anyhow::anyhow!("invalid uri").into());
    };
    let device = st.engine.device().await.map(|d| format!("&device_id={d}")).unwrap_or_default();
    let count = uris.len();
    for (i, uri) in uris.iter().enumerate() {
        if i > 0 {
            tokio::time::sleep(Duration::from_millis(120)).await;
        }
        st.web.post(&format!("/me/player/queue?uri={uri}{device}"), None).await?;
        st.engine.note_queued(std::slice::from_ref(uri)).await;
    }
    st.queue_changed().await;
    Ok(Json(json!({ "queued": count })))
}

async fn player_state(State(st): Shared) -> Json<crate::models::PlayerState> {
    Json(st.engine.current().await)
}

#[derive(Deserialize)]
struct PlayBody {
    context_uri: Option<String>,
    #[serde(default)]
    uris: Vec<String>,
    offset_uri: Option<String>,
    #[serde(default)]
    radio: bool,
}

async fn player_play(State(st): Shared, body: Option<Json<PlayBody>>) -> ApiResult<Value> {
    let (context, uris, offset, radio) = match body {
        Some(Json(b)) => (b.context_uri, b.uris, b.offset_uri, b.radio),
        None => (None, Vec::new(), None, false),
    };
    let context_ok = context
        .as_deref()
        .is_none_or(|c| c == "collection" || crate::ids::is_uri(c, &["album", "playlist", "artist", "show", "track"]) || crate::ids::is_liked_uri(c));
    // A click in the queue of a mixed list sends the songs from there on.
    if context.is_none()
        && let Some(result) = st.engine.jump(&uris).await {
            result?;
            return Ok(Json(json!({ "ok": true })));
        }
    let tracks_ok = uris.len() <= 800 && uris.iter().all(|u| crate::ids::is_uri(u, &["track", "episode"]));
    let offset_ok = offset.as_deref().is_none_or(|u| crate::ids::is_uri(u, &["track", "episode"]));
    if !(context_ok && tracks_ok && offset_ok) {
        return Err(anyhow::anyhow!("invalid playback request").into());
    }
    let played = play_or_expand(&st, context, uris, offset, radio).await;
    st.queue_changed().await;
    played?;
    Ok(Json(json!({ "ok": true })))
}

async fn context_tracks(st: &AppState, context: &str) -> Vec<String> {
    let (kind, id) = if context == "collection" || crate::ids::is_liked_uri(context) {
        ("collection", "liked".to_owned())
    } else {
        let mut parts = context.splitn(3, ':').skip(1);
        (parts.next().unwrap_or_default(), parts.next().unwrap_or_default().to_owned())
    };
    match load_collection(st, kind, &id).await {
        Ok(page) => page.tracks.into_iter().map(|t| t.uri).collect(),
        Err(_) => Vec::new(),
    }
}

async fn play_or_expand(st: &AppState, context: Option<String>, uris: Vec<String>, offset: Option<String>, radio: bool) -> anyhow::Result<()> {
    if let (Some(context), false) = (&context, radio)
        && let Some(plan) = mixed(st, context, offset.as_deref()).await {
            return st.engine.play_plan(plan, offset.is_some()).await;
        }
    let first = st.engine.play(context.clone(), uris, offset.clone(), radio).await;
    let (Err(e), Some(context), false) = (&first, context, radio) else { return first };
    let refused = { let m = format!("{e:#}"); m.contains("403") || m.contains("404") };
    if !refused {
        return first;
    }
    tracing::warn!("context play failed, playing the list instead: {e:#}");
    let all = context_tracks(st, &context).await;
    let start = offset.as_ref().and_then(|o| all.iter().position(|u| u == o)).unwrap_or(0);
    let list: Vec<String> = all.into_iter().skip(start).take(500).collect();
    if list.is_empty() {
        return first;
    }
    let lead = list[0].clone();
    st.engine.play(None, list, Some(lead), false).await
}

async fn player_audio(State(st): Shared, Json(b): Json<crate::player::AudioSettings>) -> ApiResult<Value> {
    st.engine.set_audio(b).await;
    Ok(Json(json!({ "ok": true })))
}

async fn player_toggle(State(st): Shared) -> ApiResult<Value> {
    match st.engine.take_staged_for_toggle().await {
        Some((context, uri)) => {
            st.queue_changed().await;
            match context {
                Some(context) => play_or_expand(&st, Some(context), Vec::new(), Some(uri), false).await?,
                None => st.engine.play(None, vec![uri], None, false).await?,
            }
        }
        None => st.engine.toggle().await?,
    }
    Ok(Json(json!({ "ok": true })))
}

async fn player_pause(State(st): Shared) -> ApiResult<Value> {
    st.engine.pause().await?;
    Ok(Json(json!({ "ok": true })))
}

async fn player_next(State(st): Shared) -> ApiResult<Value> {
    st.engine.next().await?;
    Ok(Json(json!({ "ok": true })))
}

async fn player_prev(State(st): Shared) -> ApiResult<Value> {
    st.engine.prev().await?;
    Ok(Json(json!({ "ok": true })))
}

#[derive(Deserialize)]
struct SeekBody {
    position_ms: u32,
}

async fn player_seek(State(st): Shared, Json(b): Json<SeekBody>) -> ApiResult<Value> {
    st.engine.seek(b.position_ms).await?;
    Ok(Json(json!({ "ok": true })))
}

#[derive(Deserialize)]
struct VolumeBody {
    percent: u8,
    #[serde(default = "yes")]
    commit: bool,
}

fn yes() -> bool {
    true
}

async fn player_volume(State(st): Shared, Json(b): Json<VolumeBody>) -> ApiResult<Value> {
    st.engine.volume(b.percent, b.commit).await?;
    Ok(Json(json!({ "ok": true })))
}

#[derive(Deserialize)]
struct ShuffleBody {
    state: bool,
}

async fn player_shuffle(State(st): Shared, Json(b): Json<ShuffleBody>) -> ApiResult<Value> {
    st.engine.shuffle(b.state).await?;
    st.queue_changed().await;
    Ok(Json(json!({ "ok": true })))
}

#[derive(Deserialize)]
struct RepeatBody {
    state: String,
}

async fn player_repeat(State(st): Shared, Json(b): Json<RepeatBody>) -> ApiResult<Value> {
    st.engine.repeat(&b.state).await?;
    st.queue_changed().await;
    Ok(Json(json!({ "ok": true })))
}

async fn events(State(st): Shared, ws: WebSocketUpgrade) -> Response {
    ws.on_upgrade(move |mut socket| async move {
        let mut rx = st.engine.subscribe();
        let initial = serde_json::to_string(&st.engine.state().await).unwrap_or_default();
        if socket.send(Message::Text(initial.into())).await.is_err() {
            return;
        }
        loop {
            tokio::select! {
                msg = rx.recv() => match msg {
                    Ok(state) => {
                        let text = serde_json::to_string(&state).unwrap_or_default();
                        if socket.send(Message::Text(text.into())).await.is_err() {
                            break;
                        }
                    }
                    Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => continue,
                    Err(_) => break,
                },
                incoming = socket.recv() => if !matches!(incoming, Some(Ok(_))) {
                    break;
                },
            }
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A Spotify that notes what it is asked: song `n` of twenty by three
    /// artists plays, the others follow.
    async fn spotify() -> (Arc<AppState>, Arc<std::sync::Mutex<Vec<String>>>, Arc<std::sync::atomic::AtomicUsize>) {
        let asked = Arc::new(std::sync::Mutex::new(Vec::new()));
        let playing = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let (notes, at) = (asked.clone(), playing.clone());
        let answer = move |uri: axum::http::Uri| async move {
            let path = uri.path().to_owned();
            notes.lock().unwrap().push(path.clone());
            let song = |n: usize| json!({ "id": format!("song{n}"), "uri": format!("spotify:track:song{n}"), "name": n.to_string(), "type": "track", "artists": [], "duration_ms": 1000 });
            let n = at.load(Ordering::SeqCst);
            Json(match path.strip_prefix("/artists/") {
                Some(id) => json!({ "id": id, "uri": format!("spotify:artist:{id}"), "name": id, "followers": { "total": 7 } }),
                None if path == "/me/player/queue" => json!({ "currently_playing": song(n), "queue": (n + 1..=n + 20).map(song).collect::<Vec<_>>() }),
                None => json!([false]),
            })
        };
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, Router::new().fallback(answer)).await });
        let config: Config = serde_json::from_value(json!({
            "api": { "host": "127.0.0.1", "port": 1 },
            "spotify": { "client_id": "test", "redirect_uri": "", "scopes": [] },
            "player": { "device_name": "Rustify", "initial_volume": 70 },
        }))
        .unwrap();
        let auth = Arc::new(Auth::for_test(&["token"]));
        (AppState::with(config, auth.clone(), WebApi::at(auth, &base)), asked, playing)
    }

    #[tokio::test]
    async fn added_songs_are_told_without_asking() {
        let (st, asked, _) = spotify().await;
        assert!(added(State(st.clone())).await.is_err(), "not known is not the same as none");
        let saved = ["spotify:track:one", "spotify:album:two", "spotify:local:a:b:c:3"].map(String::from).to_vec();
        st.saved.has("spotify:track:x", async |_| Ok(saved)).await;
        st.saved.changed("spotify:track:new", true).await;
        st.saved.changed("spotify:track:one", false).await;
        let Json(mut songs) = added(State(st.clone())).await.ok().unwrap();
        songs.liked.sort();
        assert_eq!(songs.liked, ["spotify:local:a:b:c:3", "spotify:track:new"]);
        assert!(asked.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn an_hour_of_songs_asks_little() {
        let (st, asked, playing) = spotify().await;
        st.artists.clear().await;
        st.saved.has("spotify:track:x", async |_| Ok(vec!["spotify:track:song3".into()])).await;
        st.saved.has("spotify:artist:x", async |_| Ok(vec!["spotify:artist:countedB".into()])).await;
        for n in 0..17 {
            playing.store(n, Ordering::SeqCst);
            st.engine.now_plays(&format!("spotify:track:song{n}")).await;
            let by = ["countedA", "countedB", "countedC"][n % 3];
            let Json(card) = artist(State(st.clone()), Id(by.into())).await.ok().unwrap();
            assert_eq!((card.name.as_str(), card.followers, card.following), (by, Some(7), by == "countedB"));
            let Json(song) = saved(State(st.clone()), Id(format!("song{n}"))).await.ok().unwrap();
            assert_eq!(song.liked, n == 3);
            let Json(up) = queue(State(st.clone())).await.ok().unwrap();
            assert_eq!(up.now.unwrap().uri, format!("spotify:track:song{n}"));
            assert_eq!(up.next[0].uri, format!("spotify:track:song{}", n + 1));
        }
        let mut all = asked.lock().unwrap().clone();
        all.sort();
        assert_eq!(all, ["/artists/countedA", "/artists/countedB", "/artists/countedC", "/me/player/queue", "/me/player/queue"]);
        asked.lock().unwrap().clear();
        // Shuffled, the songs left of the last answer are not what comes next.
        st.queue_changed().await;
        assert!(queue(State(st.clone())).await.is_ok());
        assert_eq!(asked.lock().unwrap().as_slice(), ["/me/player/queue"]);
    }

    #[test]
    fn public_audio_addresses() {
        assert!(public_https("https://cdn.example.com/a.mp3"));
        assert!(!public_https("http://cdn.example.com/a.mp3"));
        assert!(!public_https("https://127.0.0.1/a.mp3"));
        assert!(!public_https("https://[::1]/a.mp3"));
        assert!(!public_https("https://localhost/a.mp3"));
        assert!(!public_https("https://router.local/a.mp3"));
        assert!(!public_https("https://user@cdn.example.com/a.mp3"));
        assert!(!public_https("file:///C:/a.mp3"));
    }

    #[test]
    fn plugin_paths() {
        assert!(plugin_path_ok("/v1/me/top/artists?limit=5"));
        assert!(plugin_path_ok("/v1/search?q=lucid%20dreams&type=track"));
        assert!(!plugin_path_ok("/v2/me"));
        assert!(!plugin_path_ok("/v1/../token"));
        assert!(!plugin_path_ok("https://evil.example/v1/me"));
        assert!(!plugin_path_ok("/v1//me"));
        assert!(!plugin_path_ok("/v1/me
"));
    }
}
