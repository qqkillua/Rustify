use crate::{
    auth::Auth,
    config::Config,
    models::{ArtistRef, NowPlaying, PlayerState},
    plan::{Heard, Plan, Start},
    web::WebApi,
    webplayer::WebPlayer,
};
use anyhow::anyhow;
use librespot::{
    core::{SpotifyUri, authentication::Credentials, cache::Cache, config::SessionConfig, session::Session},
};
use serde_json::{Value, json};
use std::{
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use tokio::sync::{RwLock, broadcast, mpsc};

pub struct Engine {
    web: WebApi,
    auth: Arc<Auth>,
    player: Mutex<Option<WebPlayer>>,
    device: RwLock<Option<String>>,
    session: RwLock<Option<Session>>,
    state: RwLock<PlayerState>,
    events: broadcast::Sender<PlayerState>,
    user_id: RwLock<String>,
    error: RwLock<Option<String>>,
    status: RwLock<&'static str>,
    pending: Mutex<Option<(&'static str, Instant)>>,
    staged: Mutex<Option<(Option<String>, String)>>,
    remote: RwLock<Option<String>>,
    remote_state: RwLock<Option<(Instant, PlayerState)>>,
    pub connecting: std::sync::atomic::AtomicBool,
    remote_failures: std::sync::atomic::AtomicU32,
    token_pending: std::sync::atomic::AtomicBool,
    audio: std::sync::Mutex<AudioSettings>,
    external: std::sync::Mutex<Option<External>>,
    /// The id and name of the device last found to play instead of this one.
    remote_name: Mutex<(String, String)>,
    library: Arc<crate::local::Library>,
    /// Where the page finds covers of local files.
    origin: String,
    plan: Mutex<Option<Active>>,
    /// Shuffle and repeat as the listener left them, to give back to
    /// Spotify's player: it plays the runs of a plan with both off.
    modes: Mutex<Option<(bool, String)>>,
    modes_sent: Mutex<Option<Instant>>,
    /// Songs added to Spotify's queue by hand while a plan plays.
    queued: Mutex<Vec<String>>,
    turn: tokio::sync::Mutex<()>,
    #[cfg(test)]
    scripts: Mutex<Vec<String>>,
}

pub const LOCAL_PLAYER: &str = "@local";

/// How often another device is asked what it plays. Its position is reckoned
/// in between: every question spends the Web API quota.
const FOLLOWING: Duration = Duration::from_secs(30);
/// How long a song of a plan may take to start. Until then Spotify's player
/// still speaks of the song before it.
const STARTING: Duration = Duration::from_secs(10);
/// After this long, another song than the one asked for is a copy of it.
const COPY_GRACE: Duration = Duration::from_millis(1500);
/// How long Spotify's player may go on after a local file took over.
const LETTING_GO: Duration = Duration::from_secs(8);
/// The least time between two tries to set shuffle and repeat right.
const MODES_SPACING: Duration = Duration::from_secs(5);
/// How many songs in a row may fail before a plan gives up.
const MAX_FAILURES: usize = 20;

/// The plan that plays, and what is known of the player it is on.
struct Active {
    plan: Plan,
    /// Counts the starts, so a turn decided before another start is dropped.
    turns: u64,
    starting: Option<Instant>,
    /// The song whose end the page reports, for the next one to start.
    watched: Option<String>,
    heard: Option<Playing>,
    /// The song heard before the one being started.
    before: String,
    /// A copy Spotify plays for a song, without saying which one it is for.
    copy: Option<(String, String)>,
    failures: usize,
}

struct Playing {
    uri: String,
    position: u64,
    duration: u64,
    paused: bool,
    at: Instant,
}

impl Playing {
    fn position_now(&self) -> u64 {
        self.position + if self.paused { 0 } else { self.at.elapsed().as_millis() as u64 }
    }

    fn ending(&self) -> bool {
        self.duration > 0 && self.position_now() + 3000 >= self.duration
    }
}

/// What a state of Spotify's player means for the plan.
#[derive(Debug, PartialEq)]
enum Turn {
    Show,
    /// It is about the song before the one being started.
    Wait,
    /// The run is over: this start of the plan is due.
    Next(u64),
    /// Something else was put on, from a phone say.
    Leave,
}

#[derive(Debug, Clone)]
struct External {
    plugin: String,
    seq: u64,
    since: Instant,
}

#[derive(Debug, Clone, serde::Deserialize)]
pub struct ExternalTrack {
    pub url: String,
    #[serde(default)]
    pub title: String,
    #[serde(default)]
    pub artist: String,
    #[serde(default)]
    pub album: String,
    #[serde(default)]
    pub image: String,
    #[serde(default)]
    pub id: String,
    #[serde(default)]
    pub start_ms: u32,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct AudioSettings {
    pub eq: bool,
    pub bands: [f32; 6],
    pub level: String,
    pub mono: bool,
    pub curve: String,
    #[serde(default)]
    pub fade: u8,
    #[serde(default = "very_high")]
    pub quality: String,
    #[serde(default = "enabled")]
    pub normalize: bool,
}

fn very_high() -> String {
    "very_high".into()
}

fn enabled() -> bool {
    true
}

impl Default for AudioSettings {
    fn default() -> Self {
        Self { eq: false, bands: [0.0; 6], level: "normal".into(), mono: false, curve: "natural".into(), fade: 0, quality: very_high(), normalize: true }
    }
}

impl AudioSettings {
    pub fn sanitized(mut self) -> Self {
        for band in self.bands.iter_mut() {
            *band = if band.is_finite() { band.clamp(-12.0, 12.0) } else { 0.0 };
        }
        if !matches!(self.level.as_str(), "quiet" | "normal" | "loud") {
            self.level = "normal".into();
        }
        self.fade = self.fade.min(12);
        if self.quality != "high" {
            self.quality = very_high();
        }
        if !matches!(self.curve.as_str(), "linear" | "natural" | "gentle") {
            self.curve = "natural".into();
        }
        self
    }

    pub fn gain(&self, percent: u8) -> f32 {
        let position = percent.min(100) as f32 / 100.0;
        let exponent = match self.curve.as_str() {
            "linear" => 1.0,
            "gentle" => 3.0,
            _ => 2.0,
        };
        position.powf(exponent)
    }
}

impl Active {
    fn claim(&mut self) -> u64 {
        self.turns += 1;
        self.starting = Some(Instant::now());
        self.watched = None;
        self.turns
    }

    /// Watches the song playing when the plan goes on after it.
    fn watch_end(&mut self, repeat: bool, queue_waits: bool) {
        let ends = self.plan.ends_run() && self.plan.more(repeat) && !queue_waits;
        self.watched = self.heard.as_ref().filter(|_| ends).map(|heard| heard.uri.clone());
    }

    fn follow(&mut self, state: &Value, repeat: bool, queued: &mut Vec<String>) -> Turn {
        let text = |path: &str| state.pointer(path).and_then(Value::as_str).unwrap_or_default();
        let number = |path: &str| state.pointer(path).and_then(Value::as_u64).unwrap_or(0);
        let mut heard = Heard { uri: text("/track/uri"), linked: text("/track/linked"), name: text("/track/name") };
        let paused = state.get("paused").and_then(Value::as_bool).unwrap_or(true);
        let position = number("/position");
        if let Some(since) = self.starting {
            let known = self.plan.is_current(heard);
            let other = !heard.uri.is_empty() && heard.uri != self.before && since.elapsed() > COPY_GRACE;
            if (paused || !known && !other) && since.elapsed() < STARTING {
                return Turn::Wait;
            }
            self.starting = None;
            if !paused && !known && other && !foreign(text("/context"), self.plan.context.as_deref()) {
                self.copy = Some((heard.uri.to_owned(), self.plan.current().uri.clone()));
            }
        }
        let copy = self.copy.clone();
        if let Some((_, own)) = copy.as_ref().filter(|(copy, _)| copy == heard.uri) {
            heard.linked = own;
        }
        let more = self.plan.more(repeat);
        let ending = self.heard.as_ref().is_some_and(Playing::ending);
        if paused {
            self.heard = self.heard.take().map(|heard| Playing { position, paused, at: Instant::now(), ..heard });
            // It stops at the end of its list and goes back to the start.
            let ended = ending && position == 0 && self.plan.ends_run() && more && queued.is_empty();
            return if ended { Turn::Next(self.claim()) } else { Turn::Show };
        }
        if heard.uri.is_empty() {
            return Turn::Show;
        }
        self.heard = Some(Playing { uri: heard.uri.to_owned(), position, duration: number("/track/duration"), paused, at: Instant::now() });
        if self.plan.follow(heard) {
            self.failures = 0;
        } else if let Some(at) = queued.iter().position(|uri| uri == heard.uri || uri == heard.linked) {
            queued.drain(..=at);
        } else if foreign(text("/context"), self.plan.context.as_deref()) {
            return Turn::Leave;
        } else if self.plan.ends_run() && more {
            return Turn::Next(self.claim());
        } else if number("/left") == 0 && more {
            self.watched = Some(heard.uri.to_owned());
            return Turn::Show;
        }
        self.watch_end(repeat, !queued.is_empty());
        Turn::Show
    }
}

/// What another device plays by now, `since` it was asked. `None` when it is
/// time to ask again: after a while, or once its song is over.
fn reckoned(state: &PlayerState, since: Duration) -> Option<PlayerState> {
    let mut state = state.clone();
    if state.is_playing {
        state.position_ms = state.position_ms.saturating_add(since.as_millis() as u32);
        let over = state.track.as_ref().is_some_and(|track| track.duration_ms > 0 && state.position_ms > track.duration_ms);
        if over && since > Duration::from_secs(4) {
            return None;
        }
    }
    (since < FOLLOWING).then_some(state)
}

/// Whether Spotify's player plays from a list that is not the plan's.
fn foreign(context: &str, own: Option<&str>) -> bool {
    let list = crate::ids::is_uri(context, &["album", "playlist", "artist", "show"]) || crate::ids::is_liked_uri(context);
    list && own != Some(context)
}

impl Engine {
    pub fn new(config: &Config, auth: Arc<Auth>, web: WebApi, library: Arc<crate::local::Library>) -> Arc<Self> {
        let volume = config.player.initial_volume;
        let (events, _) = broadcast::channel(64);
        let engine = Arc::new(Self {
            web,
            auth,
            player: Mutex::new(None),
            device: RwLock::new(None),
            session: RwLock::new(None),
            state: RwLock::new(PlayerState {
                volume,
                repeat: "off".into(),
                ..Default::default()
            }),
            events,
            user_id: RwLock::new(String::new()),
            error: RwLock::new(None),
            status: RwLock::new("idle"),
            pending: Mutex::new(None),
            staged: Mutex::new(None),
            remote: RwLock::new(None),
            remote_state: RwLock::new(None),
            connecting: std::sync::atomic::AtomicBool::new(false),
            remote_failures: std::sync::atomic::AtomicU32::new(0),
            token_pending: std::sync::atomic::AtomicBool::new(false),
            audio: std::sync::Mutex::new(AudioSettings::default()),
            external: std::sync::Mutex::new(None),
            remote_name: Mutex::new(Default::default()),
            library,
            origin: format!("http://{}:{}", config.api.host, config.api.port),
            plan: Mutex::new(None),
            modes: Mutex::new(None),
            modes_sent: Mutex::new(None),
            queued: Mutex::new(Vec::new()),
            turn: tokio::sync::Mutex::new(()),
            #[cfg(test)]
            scripts: Mutex::new(Vec::new()),
        });
        tokio::spawn(Arc::clone(&engine).mirror_remote());
        engine
    }

    async fn mirror_remote(self: Arc<Self>) {
        let mut last: Option<(String, bool, u32)> = None;
        loop {
            tokio::time::sleep(Duration::from_secs(5)).await;
            self.pass_silence();
            if self.remote().await.is_none() {
                last = None;
                continue;
            }
            let state = self.current().await;
            if self.remote().await.is_none() {
                let _ = self.events.send(self.state().await);
                continue;
            }
            let key = (state.track.as_ref().map(|t| t.uri.clone()).unwrap_or_default(), state.is_playing, state.position_ms / 5000);
            if last.as_ref() != Some(&key) || state.is_playing {
                last = Some(key);
                let _ = self.events.send(state);
            }
        }
    }

    pub async fn set_remote(&self, device: Option<String>) {
        // A device that only was the last to play takes nothing from a local
        // file, which Spotify does not know of.
        if device.is_some() && self.external_plugin().is_none() {
            self.drop_plan(false).await;
        }
        let mut remote = self.remote.write().await;
        if *remote != device {
            *remote = device;
            *self.remote_state.write().await = None;
        }
    }

    /// Lets go of what plays here for another device to go on.
    pub async fn hand_over(&self) {
        self.drop_plan(false).await;
        self.stop_external().await;
    }

    pub fn name_followed(&self, device: &str, name: &str) {
        if let Ok(mut known) = self.remote_name.lock() {
            *known = (device.to_owned(), name.to_owned());
        }
    }

    /// The name of the device that plays instead of this one, while it is
    /// being followed.
    pub async fn followed(&self) -> Option<String> {
        let device = self.remote().await?;
        self.remote_name.lock().ok().filter(|known| known.0 == device).map(|known| known.1.clone())
    }

    async fn remote(&self) -> Option<String> {
        self.remote.read().await.clone()
    }

    pub async fn current(&self) -> PlayerState {
        let Some(device) = self.remote().await else { return self.state().await };
        if let Some((at, state)) = self.remote_state.read().await.as_ref()
            && let Some(state) = reckoned(state, at.elapsed()) {
                return state;
            }
        let v = match self.web.get::<Value>("/me/player?additional_types=episode").await {
            Ok(v) => v,
            Err(e) => {
                let failures = self.remote_failures.fetch_add(1, std::sync::atomic::Ordering::SeqCst) + 1;
                if failures >= 3 {
                    tracing::warn!("stopped following the other device: {e:#}");
                    self.set_remote(None).await;
                }
                return self.state().await;
            }
        };
        self.remote_failures.store(0, std::sync::atomic::Ordering::SeqCst);
        let active = v.pointer("/device/id").and_then(Value::as_str).unwrap_or_default();
        if v.is_null() || active != device {
            self.set_remote(None).await;
            return self.state().await;
        }
        let local = self.state().await;
        let state = PlayerState {
            ready: local.ready,
            track: v.get("item").filter(|t| !t.is_null()).map(now_playing).or(local.track),
            is_playing: v.get("is_playing").and_then(Value::as_bool).unwrap_or(false),
            position_ms: v.get("progress_ms").and_then(Value::as_u64).unwrap_or(0) as u32,
            shuffle: v.get("shuffle_state").and_then(Value::as_bool).unwrap_or(false),
            repeat: v.get("repeat_state").and_then(Value::as_str).unwrap_or("off").to_owned(),
            volume: v.pointer("/device/volume_percent").and_then(Value::as_u64).map(|p| p.min(100) as u8).unwrap_or(local.volume),
            context: v.pointer("/context/uri").and_then(Value::as_str).map(str::to_owned),
            plugin_audio: None,
        };
        *self.remote_state.write().await = Some((Instant::now(), state.clone()));
        state
    }

    async fn remote_command(&self, method: &str, path: &str, body: Option<Value>) -> Option<anyhow::Result<()>> {
        let device = self.remote().await?;
        let sep = if path.contains('?') { '&' } else { '?' };
        let url = format!("{path}{sep}device_id={device}");
        let result = match method {
            "POST" => self.web.post(&url, body).await.map(|_| ()),
            _ => self.web.put(&url, body).await,
        };
        *self.remote_state.write().await = None;
        Some(result)
    }

    pub fn subscribe(&self) -> broadcast::Receiver<PlayerState> {
        self.events.subscribe()
    }

    pub async fn state(&self) -> PlayerState {
        self.state.read().await.clone()
    }

    pub async fn is_ready(&self) -> bool {
        self.device.read().await.is_some()
    }

    pub async fn device(&self) -> Option<String> {
        self.device.read().await.clone()
    }

    pub async fn error(&self) -> Option<String> {
        self.error.read().await.clone()
    }

    pub async fn set_error(&self, error: Option<String>) {
        if error.is_some() {
            *self.status.write().await = "error";
        }
        *self.error.write().await = error;
    }

    pub fn has_credentials(&self) -> bool {
        let dir = Config::data_dir();
        dir.join("credentials.bin").exists() || dir.join("credentials.json").exists()
    }

    fn sealed_credentials() -> Option<Credentials> {
        let raw = std::fs::read(Config::data_dir().join("credentials.bin")).ok()?;
        serde_json::from_slice(&crate::vault::open(&raw)?).ok()
    }

    fn seal_session(session: &Session) {
        use librespot::protocol::authentication::AuthenticationType;
        let dir = Config::data_dir();
        let credentials = Credentials {
            username: Some(session.username()),
            auth_type: AuthenticationType::AUTHENTICATION_STORED_SPOTIFY_CREDENTIALS,
            auth_data: session.auth_data(),
        };
        let sealed = serde_json::to_vec(&credentials).ok().and_then(|raw| crate::vault::seal(&raw));
        if let Some(sealed) = sealed
            && std::fs::write(dir.join("credentials.bin"), sealed).is_ok() {
                let _ = std::fs::remove_file(dir.join("credentials.json"));
            }
    }

    pub async fn status(&self) -> &'static str {
        *self.status.read().await
    }

    pub async fn session(&self) -> Option<Session> {
        self.session.read().await.clone()
    }

    pub async fn session_or_wait(&self, timeout: Duration) -> Option<Session> {
        let start = Instant::now();
        loop {
            if let Some(session) = self.session().await {
                return Some(session);
            }
            if !self.has_credentials() || start.elapsed() >= timeout {
                return None;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    pub async fn shutdown(&self) {
        self.call("disconnect", &[]);
        *self.device.write().await = None;
        if let Some(session) = self.session.write().await.take() {
            session.shutdown();
        }
        *self.user_id.write().await = String::new();
        *self.status.write().await = "idle";
        *self.error.write().await = None;
        let volume = self.state.read().await.volume;
        self.update(|s| {
            *s = PlayerState { volume, repeat: "off".into(), ..Default::default() };
        })
        .await;
        let _ = std::fs::remove_file(Config::data_dir().join("credentials.json"));
        let _ = std::fs::remove_file(Config::data_dir().join("credentials.bin"));
        let _ = std::fs::remove_file(Config::data_dir().join("last.json"));
        let _ = std::fs::remove_file(Config::data_dir().join("history.json"));
        let _ = std::fs::remove_file(Config::data_dir().join("tracks.json"));
    }

    pub async fn start_player(self: &Arc<Self>, config: &Config) -> anyhow::Result<()> {
        if self.player.lock().map(|p| p.is_some()).unwrap_or(true) {
            if self.device().await.is_none() {
                *self.status.write().await = "connecting";
                self.call("connect", &[]);
            }
            return Ok(());
        }
        *self.status.write().await = "connecting";

        let query = url::form_urlencoded::Serializer::new(String::new())
            .append_pair("name", &config.player.device_name)
            .append_pair("volume", &(config.player.initial_volume as f32 / 100.0).to_string())
            .finish();
        let url = format!("http://{}:{}/webplayer?{query}", config.api.host, config.api.port);

        let (tx, rx) = mpsc::unbounded_channel();
        let player = WebPlayer::spawn(url, Config::data_dir().join("webview"), tx)?;
        if let Ok(mut slot) = self.player.lock() {
            *slot = Some(player);
        }
        tokio::spawn(Arc::clone(self).listen(rx));
        tracing::info!("web player starting");
        Ok(())
    }

    pub async fn start_session(&self, redirect_uri: &str, interactive: bool) -> anyhow::Result<()> {
        use std::sync::atomic::Ordering;
        if self.session.read().await.is_some() || self.connecting.swap(true, Ordering::SeqCst) {
            return Ok(());
        }
        let result = self.connect_session(redirect_uri, interactive).await;
        self.connecting.store(false, Ordering::SeqCst);
        result
    }

    async fn connect_session(&self, redirect_uri: &str, interactive: bool) -> anyhow::Result<()> {
        let dir = Config::data_dir();
        let legacy = Cache::new(Some(dir.clone()), None, None, None)?;
        let cache = Cache::new(None, Some(dir.clone()), None, None)?;
        let session_config = SessionConfig::default();
        let credentials = match Self::sealed_credentials().or_else(|| legacy.credentials()) {
            Some(credentials) => credentials,
            None if interactive => {
                tracing::info!("library session login required, opening browser");
                let token = crate::oauth::authorize(&session_config.client_id, redirect_uri, &["streaming"]).await?;
                Credentials::with_access_token(token.access_token)
            }
            None => return Err(anyhow!("no saved library session")),
        };

        let session = Session::new(session_config, Some(cache.clone()));
        tokio::time::timeout(Duration::from_secs(30), session.connect(credentials, false))
            .await
            .map_err(|_| anyhow!("library session timed out"))??;
        Self::seal_session(&session);
        *self.user_id.write().await = session.username();
        *self.session.write().await = Some(session.clone());
        tracing::info!("library session ready as {}", session.username());
        Ok(())
    }

    fn eval(&self, script: String) {
        #[cfg(test)]
        self.scripts.lock().unwrap().push(script.clone());
        if let Ok(player) = self.player.lock()
            && let Some(player) = player.as_ref() {
                player.eval(script);
            }
    }

    fn call(&self, method: &str, args: &[Value]) {
        let args = args.iter().map(Value::to_string).collect::<Vec<_>>().join(",");
        let sep = if args.is_empty() { "" } else { "," };
        self.eval(format!("rustify.call({}{sep}{args})", json!(method)));
    }

    async fn listen(self: Arc<Self>, mut rx: mpsc::UnboundedReceiver<String>) {
        while let Some(raw) = rx.recv().await {
            let Ok(msg) = serde_json::from_str::<Value>(&raw) else { continue };
            match msg.get("type").and_then(Value::as_str).unwrap_or_default() {
                "token" => {
                    use std::sync::atomic::Ordering;
                    if self.token_pending.swap(true, Ordering::SeqCst) {
                        continue;
                    }
                    let engine = Arc::clone(&self);
                    tokio::spawn(async move {
                        let mut wait = 2u64;
                        for attempt in 0..60u32 {
                            match engine.auth.access_token().await {
                                Ok(token) => {
                                    engine.eval(format!("rustify.token({})", json!(token)));
                                    break;
                                }
                                Err(e) if attempt == 0 => tracing::warn!("player token: {e:#}, waiting for login"),
                                Err(_) => {}
                            }
                            tokio::time::sleep(Duration::from_secs(wait)).await;
                            wait = (wait * 2).min(30);
                        }
                        engine.token_pending.store(false, Ordering::SeqCst);
                    });
                }
                "ready" => {
                    let device = msg.get("device_id").and_then(Value::as_str).unwrap_or_default().to_owned();
                    tracing::info!("web player ready as device {device}");
                    *self.device.write().await = Some(device);
                    *self.status.write().await = "ready";
                    *self.error.write().await = None;
                    self.update(|s| s.ready = true).await;
                    self.push_audio();
                    let volume = self.state.read().await.volume;
                    let gain = self.audio.lock().map(|a| a.gain(volume)).unwrap_or(volume as f32 / 100.0);
                    self.call("setVolume", &[json!(gain)]);
                    if self.state.read().await.track.is_none() {
                        tokio::spawn(Arc::clone(&self).stage_last());
                    }
                }
                "not_ready" => {
                    *self.device.write().await = None;
                    *self.status.write().await = "connecting";
                    self.update(|s| s.ready = false).await;
                }
                "state" => {
                    self.settled();
                    let state = msg.get("state").cloned().unwrap_or(Value::Null);
                    if let Some(external) = self.external.lock().ok().and_then(|e| e.clone()) {
                        let paused = state.get("paused").and_then(Value::as_bool).unwrap_or(true);
                        if paused {
                            continue;
                        }
                        if external.plugin == LOCAL_PLAYER && external.since.elapsed() < LETTING_GO {
                            self.call("pause", &[]);
                            continue;
                        }
                        self.drop_plan(false).await;
                        self.stop_external().await;
                    }
                    let repeat = self.repeats().await;
                    match self.follow(&state, repeat) {
                        Turn::Wait => {}
                        Turn::Show => self.apply(&state).await,
                        Turn::Leave => {
                            self.drop_plan(false).await;
                            self.apply(&state).await;
                        }
                        Turn::Next(turn) => self.advance_soon(turn),
                    }
                }
                "turn" => {
                    let uri = msg.get("uri").and_then(Value::as_str).unwrap_or_default();
                    if self.external_plugin().is_none()
                        && let Some(turn) = self.claim(uri) {
                            self.advance_soon(turn);
                        }
                }
                "key" => {
                    let engine = Arc::clone(&self);
                    let back = msg.get("event").and_then(Value::as_str) == Some("previous");
                    tokio::spawn(async move {
                        let result = if back { engine.prev().await } else { engine.next().await };
                        if let Err(e) = result {
                            tracing::warn!("media key: {e:#}");
                        }
                    });
                }
                "external" => {
                    if self.external_plugin().is_none() {
                        continue;
                    }
                    match msg.get("event").and_then(Value::as_str).unwrap_or_default() {
                        "state" => {
                            let paused = msg.get("paused").and_then(Value::as_bool).unwrap_or(true);
                            let position = msg.get("position").and_then(Value::as_u64).unwrap_or(0) as u32;
                            let duration = msg.get("duration").and_then(Value::as_u64).unwrap_or(0) as u32;
                            if !paused {
                                self.planned(|active| {
                                    active.starting = None;
                                    active.failures = 0;
                                });
                            }
                            self.update(|s| {
                                s.is_playing = !paused;
                                s.position_ms = position;
                                if let Some(track) = s.track.as_mut()
                                    && duration > 0 {
                                        track.duration_ms = duration;
                                    }
                            })
                            .await;
                        }
                        event @ ("ended" | "next" | "previous" | "error") => {
                            let message = msg.get("message").and_then(Value::as_str).unwrap_or_default().chars().take(200).collect();
                            if self.external_plugin().as_deref() == Some(LOCAL_PLAYER) {
                                self.local_event(event, message);
                            } else {
                                self.external_event(event, message).await;
                            }
                        }
                        _ => {}
                    }
                }
                "error" => {
                    let kind = msg.get("kind").and_then(Value::as_str).unwrap_or_default().to_owned();
                    let message = msg.get("message").and_then(Value::as_str).unwrap_or_default().to_owned();
                    tracing::warn!("web player {kind}: {message}");
                    match kind.as_str() {
                        "initialization_error" => {
                            self.set_error(Some("This PC can't play protected audio (WebView2 is missing or outdated)".into())).await
                        }
                        "account_error" => self.set_error(Some("Spotify Premium is required for playback".into())).await,
                        _ => {}
                    }
                }
                _ => {}
            }
        }
    }

    async fn stage_last(self: Arc<Self>) {
        if let Ok(current) = self.web.get::<Value>("/me/player").await
            && current.get("is_playing").and_then(Value::as_bool).unwrap_or(false) {
                return;
            }
        let remote = match self.web.get::<Value>("/me/player/recently-played?limit=1").await {
            Ok(recent) => recent.pointer("/items/0").and_then(|item| {
                let track = item.get("track").filter(|t| !t.is_null())?;
                let context = item.pointer("/context/uri").and_then(Value::as_str).map(str::to_owned);
                Some((context, now_playing(track)))
            }),
            Err(_) => None,
        };
        // Spotify does not know the list a run of a plan came from.
        let last = read_last();
        let found = match (remote, last) {
            (Some((None, playing)), Some((context, own))) if own.uri == playing.uri => Some((context, playing)),
            (remote, last) => remote.or(last),
        };
        let Some((context, playing)) = found else { return };
        if playing.uri.is_empty() {
            return;
        }
        if let Ok(mut staged) = self.staged.lock() {
            *staged = Some((context.clone(), playing.uri.clone()));
        }
        self.update(|s| {
            if s.track.is_none() {
                s.track = Some(playing);
                s.context = context;
                s.is_playing = false;
                s.position_ms = 0;
            }
        })
        .await;
    }

    async fn remember_last(&self, context: Option<String>, playing: &NowPlaying) {
        let changed = self.state.read().await.track.as_ref().is_none_or(|t| t.uri != playing.uri);
        if !changed || playing.duration_ms < 15_000 {
            return;
        }
        if let Ok(raw) = serde_json::to_vec(&json!({ "context": context, "track": playing })) {
            let _ = std::fs::write(Config::data_dir().join("last.json"), raw);
        }
        let mut history = read_history();
        history.retain(|t| t.uri != playing.uri);
        history.insert(0, playing.clone());
        history.truncate(50);
        if let Ok(raw) = serde_json::to_vec(&history) {
            let _ = std::fs::write(Config::data_dir().join("history.json"), raw);
        }
    }

    pub async fn set_audio(&self, settings: AudioSettings) {
        let settings = settings.sanitized();
        if let Ok(mut audio) = self.audio.lock() {
            *audio = settings.clone();
        }
        self.eval(format!("window.rustifyAudio && rustifyAudio.apply({})", json!(settings)));
        let volume = self.state.read().await.volume;
        let gain = settings.gain(volume);
        self.call("setVolume", &[json!(gain)]);
    }

    fn push_audio(&self) {
        let settings = self.audio.lock().map(|a| a.clone()).unwrap_or_default();
        self.eval(format!("window.rustifyAudio && rustifyAudio.apply({})", json!(settings)));
    }

    pub fn staged(&self) -> Option<(Option<String>, String)> {
        self.staged.lock().ok().and_then(|s| s.clone())
    }

    fn take_staged(&self) -> Option<(Option<String>, String)> {
        self.staged.lock().ok().and_then(|mut s| s.take())
    }

    async fn apply(&self, state: &Value) {
        if state.is_null() {
            self.update(|s| s.is_playing = false).await;
            return;
        }
        let track = state.get("track").filter(|t| !t.is_null()).map(now_playing);
        let paused = state.get("paused").and_then(Value::as_bool).unwrap_or(true);
        let position = state.get("position").and_then(Value::as_u64).unwrap_or(0) as u32;
        let shuffle = state.get("shuffle").and_then(Value::as_bool).unwrap_or(false);
        let repeat = match state.get("repeat").and_then(Value::as_u64).unwrap_or(0) {
            1 => "context",
            2 => "track",
            _ => "off",
        };
        // Spotify's player plays a run of a plan, not the list the listener
        // sees, and with its own shuffle and repeat off.
        let planned = self.planned(|active| active.plan.context.clone());
        let plan_plays = planned.is_some();
        let context = planned.unwrap_or_else(|| state.get("context").and_then(Value::as_str).filter(|c| !c.is_empty()).map(str::to_owned));
        if let Some(playing) = &track {
            self.take_staged();
            self.remember_last(context.clone(), playing).await;
        }
        if !paused {
            self.set_remote(None).await;
        }
        let kept = self.kept_modes();
        if !paused {
            self.correct_modes(shuffle, repeat).await;
        }
        self.update(|s| {
            if track.is_some() {
                s.track = track;
                s.context = context;
            }
            s.is_playing = !paused;
            s.position_ms = position;
            if plan_plays {
                return;
            }
            (s.shuffle, s.repeat) = kept.unwrap_or_else(|| (shuffle, repeat.into()));
        })
        .await;
    }

    fn kept_modes(&self) -> Option<(bool, String)> {
        self.modes.lock().ok().and_then(|modes| modes.clone())
    }

    /// The listener chose anew, so there is nothing to give back.
    fn forget_modes(&self) {
        if let Ok(mut modes) = self.modes.lock() {
            *modes = None;
        }
    }

    #[cfg(test)]
    pub async fn now_plays(&self, uri: &str) {
        let track = NowPlaying { uri: uri.into(), ..now_playing(&json!({})) };
        self.update(|s| s.track = Some(track)).await;
    }

    async fn update(&self, f: impl FnOnce(&mut PlayerState)) {
        let snapshot = {
            let mut state = self.state.write().await;
            f(&mut state);
            state.clone()
        };
        if self.remote.read().await.is_none() {
            let _ = self.events.send(snapshot);
        }
    }

    fn begin(&self, command: &'static str) {
        if let Ok(mut pending) = self.pending.lock() {
            *pending = Some((command, Instant::now()));
        }
    }

    fn settled(&self) {
        if let Some((command, at)) = self.pending.lock().ok().and_then(|mut p| p.take()) {
            tracing::info!("latency: {command} -> state in {} ms", at.elapsed().as_millis());
        }
    }

    async fn require_device(&self) -> anyhow::Result<String> {
        self.device().await.ok_or_else(|| anyhow!("player not ready"))
    }

    async fn user_id(&self) -> anyhow::Result<String> {
        let cached = self.user_id.read().await.clone();
        if !cached.is_empty() {
            return Ok(cached);
        }
        let id = match self.web.get::<Value>("/me").await {
            Ok(me) => me.get("id").and_then(Value::as_str).unwrap_or_default().to_owned(),
            Err(e) => match self.session().await {
                Some(session) => session.username(),
                None => return Err(e),
            },
        };
        if id.is_empty() {
            return Err(anyhow!("could not resolve your Spotify account"));
        }
        *self.user_id.write().await = id.clone();
        Ok(id)
    }

    async fn radio(&self, track_uri: &str) -> Vec<String> {
        let Some(session) = self.session().await else { return Vec::new() };
        let Ok(uri) = SpotifyUri::from_uri(track_uri) else { return Vec::new() };
        let Ok(bytes) = session.spclient().get_radio_for_track(&uri).await else { return Vec::new() };
        serde_json::from_slice::<Value>(&bytes)
            .ok()
            .and_then(|v| v.get("mediaItems").and_then(Value::as_array).cloned())
            .unwrap_or_default()
            .iter()
            .filter_map(|item| item.get("uri").and_then(Value::as_str).map(str::to_owned))
            .filter(|uri| uri != track_uri)
            .take(50)
            .collect()
    }

    fn external_plugin(&self) -> Option<String> {
        self.external.lock().ok().and_then(|e| e.as_ref().map(|e| e.plugin.clone()))
    }

    fn planned<T>(&self, f: impl FnOnce(&mut Active) -> T) -> Option<T> {
        self.plan.lock().ok().and_then(|mut plan| plan.as_mut().map(f))
    }

    async fn repeats(&self) -> bool {
        self.state.read().await.repeat == "context"
    }

    /// Whether another device plays, which gets a list as Spotify has it.
    pub async fn follows_other_device(&self) -> bool {
        self.remote().await.is_some()
    }

    /// Whether songs are to be mixed now: what a new plan starts with.
    pub async fn shuffles(&self) -> bool {
        self.state.read().await.shuffle
    }

    /// Plays a list that holds local files. With `strict` the song it starts
    /// at was chosen, so nothing else plays when that one cannot.
    pub async fn play_plan(&self, plan: Plan, strict: bool) -> anyhow::Result<()> {
        let _turn = self.turn.lock().await;
        if let Ok(mut slot) = self.plan.lock() {
            let turns = slot.as_ref().map_or(0, |active| active.turns);
            let before = slot.take().and_then(|active| active.heard).map(|heard| heard.uri).unwrap_or_default();
            *slot = Some(Active { plan, turns, starting: None, watched: None, heard: None, before, copy: None, failures: 0 });
        }
        if let Ok(mut queued) = self.queued.lock() {
            queued.clear();
        }
        self.take_staged();
        self.forget_modes();
        self.eval("rustify.planned = true".into());
        self.start_planned(strict).await
    }

    /// Starts the song the plan is at, or the next one that can start.
    async fn start_planned(&self, strict: bool) -> anyhow::Result<()> {
        loop {
            let Some((start, context)) = self.planned(|active| {
                active.turns += 1;
                active.starting = Some(Instant::now());
                active.watched = None;
                if let Some(heard) = active.heard.take() {
                    active.before = heard.uri;
                }
                (active.plan.start(), active.plan.context.clone())
            }) else {
                return Ok(());
            };
            self.watch(None);
            let songs = matches!(start, Start::Songs(_));
            let result = match start {
                Start::File(uri) => match self.library.present(&uri) {
                    Some(track) => self.load_external(LOCAL_PLAYER, self.file(track, uri), context).await,
                    None => Err(anyhow!("this file isn't on this computer")),
                },
                Start::Songs(uris) => self.play_songs(uris).await,
            };
            let Err(e) = result else { return Ok(()) };
            if strict {
                self.drop_plan(true).await;
                self.update(|s| s.is_playing = false).await;
                return Err(e);
            }
            tracing::warn!("skipping a song of a mixed list: {e:#}");
            if !self.step_over(songs).await {
                self.rest_planned().await;
                return Err(e);
            }
        }
    }

    /// Goes on when Spotify took a run and played none of it: its songs may be
    /// unavailable where the listener is.
    fn pass_silence(self: &Arc<Self>) {
        let due = self.planned(|active| {
            let silent = active.starting.is_some_and(|since| since.elapsed() > STARTING + LETTING_GO);
            if !silent || active.plan.current().is_local() {
                return None;
            }
            active.failures += 1;
            (active.failures <= active.plan.len().min(MAX_FAILURES)).then(|| active.claim())
        });
        if let Some(Some(turn)) = due {
            tracing::warn!("Spotify played nothing of a mixed list's songs");
            self.planned(|active| active.plan.skip_run());
            self.advance_soon(turn);
        }
    }

    /// Goes past a song that did not play. When Spotify refuses its songs, a
    /// used-up quota say, the local files still play.
    async fn step_over(&self, songs: bool) -> bool {
        let (repeat, shuffled) = (self.repeats().await, self.shuffles().await);
        self.planned(|active| {
            active.failures += 1;
            active.failures <= active.plan.len().min(MAX_FAILURES) && if songs { active.plan.skip_to_file(repeat, shuffled) } else { active.plan.step(repeat, shuffled) }
        })
        .unwrap_or(false)
    }

    async fn play_songs(&self, uris: Vec<String>) -> anyhow::Result<()> {
        let device = self.require_device().await?;
        self.hush();
        self.update(|s| s.is_playing = true).await;
        self.begin("load");
        // Names the first song: with shuffle still on it would be any.
        let body = json!({ "uris": uris, "offset": { "position": 0 } });
        self.web.put(&format!("/me/player/play?device_id={device}"), Some(body)).await
    }

    fn file(&self, track: crate::local::LocalTrack, uri: String) -> ExternalTrack {
        ExternalTrack {
            url: format!("/local/stream/{}", track.token),
            image: track.art_path().map(|path| format!("{}{path}", self.origin)).unwrap_or_default(),
            title: track.title,
            artist: track.artist,
            album: track.album,
            id: uri,
            start_ms: 0,
        }
    }

    /// The plan stays where it is, for Play and Previous.
    async fn rest_planned(&self) {
        self.planned(|active| active.starting = None);
        self.watch(None);
        self.update(|s| s.is_playing = false).await;
    }

    /// Ends the plan. With `keep_modes` its shuffle and repeat go on in what
    /// Spotify's player plays next.
    async fn drop_plan(&self, keep_modes: bool) {
        if self.plan.lock().ok().and_then(|mut plan| plan.take()).is_none() {
            return;
        }
        self.eval("rustify.planned = false; rustify.watch(null)".into());
        if let Ok(mut queued) = self.queued.lock() {
            queued.clear();
        }
        if keep_modes {
            let state = self.state.read().await;
            if let Ok(mut modes) = self.modes.lock() {
                *modes = Some((state.shuffle, state.repeat.clone()));
            }
        }
    }

    /// Has the page say when `uri` is about to end, so that the next song
    /// starts then, before Spotify's player goes on to one of its own.
    fn watch(&self, uri: Option<String>) {
        self.eval(format!("rustify.watch({})", json!(uri)));
    }

    /// Follows Spotify's player through its run of the plan.
    fn follow(&self, state: &Value, repeat: bool) -> Turn {
        let mut queued = self.queued.lock().map(|q| q.clone()).unwrap_or_default();
        let before = queued.len();
        let followed = self.planned(|active| {
            let was = active.watched.clone();
            let turn = active.follow(state, repeat, &mut queued);
            (turn, (active.watched != was).then(|| active.watched.clone()))
        });
        if queued.len() != before
            && let Ok(mut q) = self.queued.lock() {
                *q = queued;
            }
        let Some((turn, watch)) = followed else { return Turn::Show };
        if let Some(uri) = watch {
            self.watch(uri);
        }
        turn
    }

    /// Takes the turn after the watched song, once.
    fn claim(&self, uri: &str) -> Option<u64> {
        self.planned(|active| (active.starting.is_none() && active.watched.as_deref() == Some(uri)).then(|| active.claim())).flatten()
    }

    fn advance_soon(self: &Arc<Self>, turn: u64) {
        let engine = Arc::clone(self);
        tokio::spawn(async move {
            let _turn = engine.turn.lock().await;
            if engine.planned(|active| active.turns) != Some(turn) {
                return;
            }
            let (repeat, shuffled) = (engine.repeats().await, engine.shuffles().await);
            if engine.planned(|active| active.plan.step(repeat, shuffled)) != Some(true) {
                engine.rest_planned().await;
            } else if let Err(e) = engine.start_planned(false).await {
                tracing::warn!("the mixed list stopped: {e:#}");
            }
        });
    }

    /// Sets Spotify's shuffle and repeat to what the plan needs, or back to
    /// the listener's own after it.
    async fn correct_modes(&self, shuffle: bool, repeat: &str) {
        let track = self.state.read().await.repeat == "track";
        let planned = self.planned(|_| (false, if track { "track" } else { "off" }.to_owned()));
        let Some(wanted) = planned.clone().or(self.kept_modes()) else { return };
        if wanted.0 == shuffle && wanted.1 == repeat {
            if planned.is_none() {
                self.forget_modes();
            }
            return;
        }
        let due = self.modes_sent.lock().is_ok_and(|mut sent| {
            let due = sent.is_none_or(|at| at.elapsed() >= MODES_SPACING);
            if due {
                *sent = Some(Instant::now());
            }
            due
        });
        if due && let Some(device) = self.device().await {
            let (web, change) = (self.web.clone(), (wanted.0 != shuffle, wanted.1 != repeat));
            tokio::spawn(async move {
                if change.0 {
                    let _ = web.put(&format!("/me/player/shuffle?state={}&device_id={device}", wanted.0), None).await.inspect_err(|e| tracing::warn!("shuffle: {e:#}"));
                }
                if change.1 {
                    let _ = web.put(&format!("/me/player/repeat?state={}&device_id={device}", wanted.1), None).await.inspect_err(|e| tracing::warn!("repeat: {e:#}"));
                }
            });
        }
    }

    /// Next and Previous within a plan. `None` when Spotify's player has the
    /// song to go to.
    async fn skip_planned(&self, forward: bool) -> Option<anyhow::Result<()>> {
        self.planned(|_| ())?;
        let _turn = self.turn.lock().await;
        let (repeat, shuffled) = (self.repeats().await, self.shuffles().await);
        let position = u64::from(self.state.read().await.position_ms);
        let queue_waits = self.queued.lock().is_ok_and(|q| !q.is_empty());
        enum Skip {
            Player,
            Restart,
            Start,
            Stay,
        }
        let skip = self.planned(|active| {
            let own = active.plan.current().is_local() || active.starting.is_some();
            if forward {
                if !own && (!active.plan.ends_run() || queue_waits || !active.plan.more(repeat)) {
                    return Skip::Player;
                }
                return if active.plan.step(repeat, shuffled) { Skip::Start } else { Skip::Stay };
            }
            let position = if active.starting.is_some() { 0 } else { active.heard.as_ref().map_or(position, Playing::position_now) };
            if position > 3000 {
                Skip::Restart
            } else if !own && !active.plan.starts_run() {
                Skip::Player
            } else if active.plan.back() {
                Skip::Start
            } else {
                Skip::Restart
            }
        })?;
        match skip {
            Skip::Player => None,
            Skip::Stay => Some(Ok(())),
            Skip::Restart => Some(self.seek(0).await),
            Skip::Start => Some(self.start_planned(false).await),
        }
    }

    /// Plays on from a song in the queue shown for the plan. False when
    /// `uris` are not the plan's.
    pub async fn jump(&self, uris: &[String]) -> Option<anyhow::Result<()>> {
        let _turn = self.turn.lock().await;
        if self.planned(|active| active.plan.jump(uris)) != Some(true) {
            return None;
        }
        Some(self.start_planned(true).await)
    }

    /// The song playing and the ones after it, while a plan plays.
    pub fn upcoming(&self, count: usize) -> Option<(String, Vec<String>)> {
        let queued = self.queued.lock().map(|q| q.clone()).unwrap_or_default();
        self.planned(|active| {
            let next = active.plan.upcoming().map(|item| item.uri.clone());
            (active.plan.current().uri.clone(), queued.into_iter().chain(next).take(count).collect())
        })
    }

    /// Notes songs that went to Spotify's own queue, which plays them before
    /// it comes to the end of its run.
    pub async fn note_queued(&self, uris: &[String]) {
        if self.planned(|_| ()).is_none() {
            return;
        }
        if let Ok(mut queued) = self.queued.lock() {
            queued.extend(uris.iter().cloned());
        }
        self.watch_again().await;
    }

    /// The end of the run moved: shuffle, repeat or the queue changed.
    async fn watch_again(&self) {
        let repeat = self.repeats().await;
        let queue_waits = self.queued.lock().is_ok_and(|q| !q.is_empty());
        let changed = self.planned(|active| {
            if active.starting.is_some() || active.plan.current().is_local() {
                return None;
            }
            let was = active.watched.clone();
            active.watch_end(repeat, queue_waits);
            (active.watched != was).then(|| active.watched.clone())
        });
        if let Some(Some(uri)) = changed {
            self.watch(uri);
        }
    }

    fn local_event(self: &Arc<Self>, event: &str, message: String) {
        let engine = Arc::clone(self);
        let event = event.to_owned();
        tokio::spawn(async move {
            let result = match event.as_str() {
                "next" => engine.next().await,
                "previous" => engine.prev().await,
                "ended" if engine.state.read().await.repeat == "track" => {
                    let _turn = engine.turn.lock().await;
                    engine.start_planned(false).await
                }
                _ => {
                    if event == "error" {
                        tracing::warn!("local file: {message}");
                        if engine.planned(|active| { active.failures += 1; active.failures > active.plan.len().min(MAX_FAILURES) }) == Some(true) {
                            return engine.rest_planned().await;
                        }
                    }
                    if let Some(turn) = engine.planned(Active::claim) {
                        engine.advance_soon(turn);
                    }
                    Ok(())
                }
            };
            if let Err(e) = result {
                tracing::warn!("local file {event}: {e:#}");
            }
        });
    }

    async fn external_event(&self, event: &str, message: String) {
        if self.external_plugin().as_deref() == Some(LOCAL_PLAYER) {
            return;
        }
        let Some((plugin, seq)) = self.external.lock().ok().and_then(|mut e| {
            let e = e.as_mut()?;
            e.seq += 1;
            Some((e.plugin.clone(), e.seq))
        }) else {
            return;
        };
        let audio = crate::models::PluginAudio { plugin, seq, event: event.into(), message };
        self.update(|s| s.plugin_audio = Some(audio)).await;
    }

    pub async fn load_plugin(&self, plugin: &str, track: ExternalTrack) -> anyhow::Result<()> {
        self.drop_plan(true).await;
        self.load_external(plugin, track, None).await
    }

    async fn load_external(&self, plugin: &str, track: ExternalTrack, context: Option<String>) -> anyhow::Result<()> {
        let same = self.external_plugin().as_deref() == Some(plugin);
        if let Ok(mut e) = self.external.lock() {
            let seq = e.as_ref().filter(|_| same).map(|e| e.seq).unwrap_or(0);
            *e = Some(External { plugin: plugin.to_owned(), seq, since: Instant::now() });
        }
        let volume = self.state.read().await.volume;
        let gain = self.audio.lock().map(|a| a.gain(volume)).unwrap_or(volume as f32 / 100.0).min(1.0);
        let image = (!track.image.is_empty()).then(|| track.image.clone());
        let playing = NowPlaying {
            id: track.id.clone(),
            uri: format!("plugin:{plugin}:{}", track.id),
            name: track.title.clone(),
            artists: if track.artist.is_empty() { Vec::new() } else { vec![crate::models::ArtistRef { id: String::new(), name: track.artist.clone() }] },
            album: track.album.clone(),
            album_id: String::new(),
            image_small: image.clone(),
            image_large: image,
            duration_ms: 0,
            explicit: false,
        };
        self.update(|s| {
            s.track = Some(playing);
            s.context = context;
            s.is_playing = true;
            s.position_ms = track.start_ms;
        })
        .await;
        let meta = json!({ "title": track.title, "artist": track.artist, "album": track.album, "image": track.image });
        self.eval(format!("rustifyExternal.load({}, {}, {}, {})", json!(track.url), meta, track.start_ms, gain));
        Ok(())
    }

    pub async fn external_command(&self, plugin: &str, action: &str, value: f64) -> anyhow::Result<()> {
        if self.external_plugin().as_deref() != Some(plugin) {
            anyhow::bail!("this plugin isn't playing audio");
        }
        match action {
            "play" => self.eval("rustifyExternal.play()".into()),
            "pause" => self.eval("rustifyExternal.pause()".into()),
            "toggle" => self.eval("rustifyExternal.toggle()".into()),
            "seek" => self.eval(format!("rustifyExternal.seek({})", value.max(0.0).round())),
            "stop" => self.stop_external().await,
            _ => anyhow::bail!("unknown audio action"),
        }
        Ok(())
    }

    /// Stops the page's own audio for a song that starts at once.
    fn hush(&self) {
        if self.external.lock().ok().and_then(|mut e| e.take()).is_some() {
            self.eval("rustifyExternal.stop()".into());
        }
    }

    pub async fn stop_external(&self) {
        let was = self.external.lock().ok().and_then(|mut e| e.take());
        if was.is_some() {
            self.eval("rustifyExternal.stop()".into());
            self.update(|s| {
                s.is_playing = false;
                s.plugin_audio = None;
            })
            .await;
        }
    }

    pub async fn play(&self, context_uri: Option<String>, uris: Vec<String>, offset: Option<String>, radio: bool) -> anyhow::Result<()> {
        if context_uri.is_none() && uris.is_empty() && self.external_plugin().is_some() {
            self.eval("rustifyExternal.play()".into());
            return Ok(());
        }
        let _turn = if context_uri.is_some() || !uris.is_empty() { Some(self.turn.lock().await) } else { None };
        if _turn.is_some() {
            self.drop_plan(true).await;
        }
        self.stop_external().await;
        let device = self.require_device().await?;
        let body = match context_uri {
            Some(track) if radio => {
                let mut list = vec![track.clone()];
                list.extend(self.radio(&track).await);
                json!({ "uris": list })
            }
            Some(uri) => {
                let context = if uri == "collection" {
                    format!("spotify:user:{}:collection", self.user_id().await?)
                } else {
                    uri
                };
                match offset {
                    Some(track) => json!({ "context_uri": context, "offset": { "uri": track } }),
                    None => json!({ "context_uri": context }),
                }
            }
            None if !uris.is_empty() => match offset {
                Some(track) => json!({ "uris": uris, "offset": { "uri": track } }),
                None => json!({ "uris": uris }),
            },
            None => {
                if let Some(result) = self.remote_command("PUT", "/me/player/play", None).await {
                    return result;
                }
                self.begin("resume");
                self.call("resume", &[]);
                return Ok(());
            }
        };
        if let Some(result) = self.remote_command("PUT", "/me/player/play", Some(body.clone())).await {
            return result;
        }
        self.begin("load");
        if self.kept_modes().is_some_and(|(shuffle, _)| shuffle) {
            // On before the list starts, or it would start at its first song.
            let _ = self.web.put(&format!("/me/player/shuffle?state=true&device_id={device}"), None).await;
        }
        self.web.put(&format!("/me/player/play?device_id={device}"), Some(body)).await
    }

    pub async fn take_staged_for_toggle(&self) -> Option<(Option<String>, String)> {
        if self.remote().await.is_some() || self.external_plugin().is_some() {
            return None;
        }
        self.take_staged()
    }

    pub async fn toggle(&self) -> anyhow::Result<()> {
        if self.external_plugin().is_some() {
            self.eval("rustifyExternal.toggle()".into());
            return Ok(());
        }
        if self.remote().await.is_some() {
            let playing = self.current().await.is_playing;
            let path = if playing { "/me/player/pause" } else { "/me/player/play" };
            if let Some(result) = self.remote_command("PUT", path, None).await {
                return result;
            }
        }
        if let Some((context, uri)) = self.take_staged() {
            let attempt = match context.clone() {
                Some(context) => self.play(Some(context), Vec::new(), Some(uri.clone()), false).await,
                None => self.play(None, vec![uri.clone()], None, false).await,
            };
            if attempt.is_err() && context.is_some() {
                return self.play(None, vec![uri], None, false).await;
            }
            return attempt;
        }
        self.planned(|active| active.starting = None);
        self.begin("toggle");
        self.call("togglePlay", &[]);
        Ok(())
    }

    pub async fn pause(&self) -> anyhow::Result<()> {
        if self.external_plugin().is_some() {
            self.eval("rustifyExternal.pause()".into());
            return Ok(());
        }
        if let Some(result) = self.remote_command("PUT", "/me/player/pause", None).await {
            return result;
        }
        self.planned(|active| active.starting = None);
        self.begin("pause");
        self.call("pause", &[]);
        Ok(())
    }

    pub async fn next(&self) -> anyhow::Result<()> {
        if let Some(result) = self.skip_planned(true).await {
            return result;
        }
        if self.external_plugin().is_some() {
            self.external_event("next", String::new()).await;
            return Ok(());
        }
        if let Some(result) = self.remote_command("POST", "/me/player/next", None).await {
            return result;
        }
        self.begin("next");
        self.call("nextTrack", &[]);
        Ok(())
    }

    pub async fn prev(&self) -> anyhow::Result<()> {
        if let Some(result) = self.skip_planned(false).await {
            return result;
        }
        if self.external_plugin().is_some() {
            self.external_event("previous", String::new()).await;
            return Ok(());
        }
        if let Some(result) = self.remote_command("POST", "/me/player/previous", None).await {
            return result;
        }
        self.begin("prev");
        self.call("previousTrack", &[]);
        Ok(())
    }

    pub async fn seek(&self, position_ms: u32) -> anyhow::Result<()> {
        if self.external_plugin().is_some() {
            self.eval(format!("rustifyExternal.seek({position_ms})"));
            return Ok(());
        }
        if let Some(result) = self.remote_command("PUT", &format!("/me/player/seek?position_ms={position_ms}"), None).await {
            return result;
        }
        self.begin("seek");
        self.call("seek", &[json!(position_ms)]);
        Ok(())
    }

    pub async fn volume(&self, percent: u8, commit: bool) -> anyhow::Result<()> {
        let percent = percent.min(100);
        if self.remote().await.is_some() {
            if !commit {
                return Ok(());
            }
            if let Some(result) = self.remote_command("PUT", &format!("/me/player/volume?volume_percent={percent}"), None).await {
                return result;
            }
        }
        let gain = self.audio.lock().map(|a| a.gain(percent)).unwrap_or(percent as f32 / 100.0);
        self.call("setVolume", &[json!(gain)]);
        self.eval(format!("window.rustifyExternal && rustifyExternal.volume({})", gain.min(1.0)));
        if commit {
            self.update(|s| s.volume = percent).await;
        } else {
            self.state.write().await.volume = percent;
        }
        Ok(())
    }

    pub async fn shuffle(&self, on: bool) -> anyhow::Result<()> {
        if self.planned(|active| active.plan.shuffle(on)).is_some() {
            self.update(|s| s.shuffle = on).await;
            self.watch_again().await;
            return Ok(());
        }
        self.forget_modes();
        if let Some(result) = self.remote_command("PUT", &format!("/me/player/shuffle?state={on}"), None).await {
            return result;
        }
        let device = self.require_device().await?;
        self.web.put(&format!("/me/player/shuffle?state={on}&device_id={device}"), None).await?;
        self.update(|s| s.shuffle = on).await;
        Ok(())
    }

    pub async fn repeat(&self, mode: &str) -> anyhow::Result<()> {
        let mode = match mode {
            "context" | "track" => mode,
            _ => "off",
        };
        let streams = self.planned(|active| !active.plan.current().is_local());
        if let Some(streams) = streams {
            let was = self.state.read().await.repeat.clone();
            self.update(|s| s.repeat = mode.into()).await;
            self.watch_again().await;
            if streams && (mode == "track") != (was == "track") {
                let device = self.require_device().await?;
                let own = if mode == "track" { "track" } else { "off" };
                return self.web.put(&format!("/me/player/repeat?state={own}&device_id={device}"), None).await;
            }
            return Ok(());
        }
        self.forget_modes();
        if let Some(result) = self.remote_command("PUT", &format!("/me/player/repeat?state={mode}"), None).await {
            return result;
        }
        let device = self.require_device().await?;
        self.web.put(&format!("/me/player/repeat?state={mode}&device_id={device}"), None).await?;
        self.update(|s| s.repeat = mode.into()).await;
        Ok(())
    }
}

pub fn read_history() -> Vec<NowPlaying> {
    std::fs::read(Config::data_dir().join("history.json"))
        .ok()
        .and_then(|raw| serde_json::from_slice(&raw).ok())
        .unwrap_or_default()
}

fn read_last() -> Option<(Option<String>, NowPlaying)> {
    let raw = std::fs::read(Config::data_dir().join("last.json")).ok()?;
    let value: Value = serde_json::from_slice(&raw).ok()?;
    let context = value.get("context").and_then(Value::as_str).map(str::to_owned);
    let track = serde_json::from_value(value.get("track")?.clone()).ok()?;
    Some((context, track))
}

fn now_playing(track: &Value) -> NowPlaying {
    let text = |v: &Value, key: &str| v.get(key).and_then(Value::as_str).unwrap_or_default().to_owned();
    let id_of = |uri: &str| uri.rsplit(':').next().unwrap_or_default().to_owned();

    let album = track.get("album").cloned().unwrap_or_default();
    let mut images: Vec<(u64, String)> = album
        .get("images")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(|img| {
            let url = img.get("url").and_then(Value::as_str)?.to_owned();
            let size = img.get("width").or_else(|| img.get("height")).and_then(Value::as_u64).unwrap_or(0);
            Some((size, url))
        })
        .collect();
    images.sort_by_key(|(size, _)| *size);
    let small = images.iter().find(|(size, _)| *size >= 64).or(images.first()).map(|(_, u)| u.clone());
    let large = images.last().map(|(_, u)| u.clone());

    NowPlaying {
        id: {
            let id = text(track, "id");
            if id.is_empty() { id_of(&text(track, "uri")) } else { id }
        },
        uri: text(track, "uri"),
        name: text(track, "name"),
        artists: track
            .get("artists")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
            .map(|a| ArtistRef { id: id_of(&text(a, "uri")), name: text(a, "name") })
            .collect(),
        album: text(&album, "name"),
        album_id: Some(text(&album, "uri")).filter(|uri| uri.starts_with("spotify:album:")).map(|uri| id_of(&uri)).unwrap_or_default(),
        image_small: small,
        image_large: large,
        duration_ms: track.get("duration").or_else(|| track.get("duration_ms")).and_then(Value::as_u64).unwrap_or(0) as u32,
        explicit: track.get("explicit").and_then(Value::as_bool).unwrap_or(false),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{local::Library, plan::Item};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    const FILE: &str = "spotify:local:Artist:Album:Song:200";
    const OTHER_FILE: &str = "spotify:local:Artist:Album:Other:100";

    /// The engine with a Spotify that notes what it is asked, and with a
    /// page whose messages the test sends.
    struct Stage {
        engine: Arc<Engine>,
        page: mpsc::UnboundedSender<String>,
        asked: Arc<Mutex<Vec<String>>>,
        refuses: Arc<std::sync::atomic::AtomicBool>,
    }

    impl Stage {
        async fn new() -> Self {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let base = format!("http://{}", listener.local_addr().unwrap());
            let asked = Arc::new(Mutex::new(Vec::new()));
            let refuses = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let (notes, refusing) = (asked.clone(), refuses.clone());
            tokio::spawn(async move {
                while let Ok((mut socket, _)) = listener.accept().await {
                    let (notes, refusing) = (notes.clone(), refusing.clone());
                    tokio::spawn(async move {
                        let mut raw = Vec::new();
                        let mut part = [0u8; 4096];
                        loop {
                            let n = socket.read(&mut part).await.unwrap_or(0);
                            raw.extend_from_slice(&part[..n]);
                            let text = String::from_utf8_lossy(&raw).into_owned();
                            let Some((head, body)) = text.split_once("\r\n\r\n") else {
                                if n == 0 { return } else { continue }
                            };
                            let length: usize = head.lines().find_map(|l| l.to_ascii_lowercase().strip_prefix("content-length:").and_then(|v| v.trim().parse().ok())).unwrap_or(0);
                            if body.len() < length && n > 0 {
                                continue;
                            }
                            let line = head.lines().next().unwrap_or_default().trim_end_matches(" HTTP/1.1").replace("&device_id=here", "").replace("?device_id=here", "");
                            let songs = serde_json::from_str::<Value>(body).ok().and_then(|v| Some(v.get("uris")?.as_array()?.iter().filter_map(Value::as_str).collect::<Vec<_>>().join(" "))).unwrap_or_default();
                            notes.lock().unwrap().push(format!("{line} {songs}").trim().to_owned());
                            let status = if refusing.load(std::sync::atomic::Ordering::SeqCst) { "500 No" } else { "204 OK" };
                            let _ = socket.write_all(format!("HTTP/1.1 {status}\r\ncontent-length: 0\r\nconnection: close\r\n\r\n").as_bytes()).await;
                            return;
                        }
                    });
                }
            });
            let config: Config = serde_json::from_value(json!({
                "api": { "host": "127.0.0.1", "port": 1 },
                "spotify": { "client_id": "test", "redirect_uri": "", "scopes": [] },
                "player": { "device_name": "Rustify", "initial_volume": 70 },
            }))
            .unwrap();
            let auth = Arc::new(Auth::for_test(&["token"]));
            let engine = Engine::new(&config, auth.clone(), WebApi::at(auth, &base), Arc::new(Library::of(&[FILE, OTHER_FILE])));
            *engine.device.write().await = Some("here".into());
            let (page, messages) = mpsc::unbounded_channel();
            tokio::spawn(Arc::clone(&engine).listen(messages));
            Self { engine, page, asked, refuses }
        }

        async fn play(&self, uris: &[&str], start: Option<usize>) {
            let list = uris.iter().map(|uri| Item::new(*uri, "")).collect();
            let plan = Plan::new(list, start, self.engine.shuffles().await, None).unwrap();
            self.engine.play_plan(plan, start.is_some()).await.unwrap();
        }

        async fn say(&self, message: Value) {
            self.page.send(message.to_string()).unwrap();
            tokio::time::sleep(Duration::from_millis(60)).await;
        }

        /// Spotify's player says what it plays, at `position` of 200 s.
        async fn hear(&self, uri: &str, position: u64) {
            self.hear_with(uri, position, json!({})).await;
        }

        async fn hear_with(&self, uri: &str, position: u64, more: Value) {
            let mut state = json!({
                "paused": false, "position": position, "shuffle": false, "repeat": 0, "context": null, "left": 2,
                "track": { "id": uri, "uri": uri, "linked": "", "name": "", "duration": 200_000, "artists": [], "album": null },
            });
            for (key, value) in more.as_object().unwrap() {
                state[key] = value.clone();
            }
            self.say(json!({ "type": "state", "state": state })).await;
        }

        async fn file(&self, event: &str) {
            self.say(json!({ "type": "external", "event": event, "paused": event != "state", "position": 100, "duration": 200_000 })).await;
        }

        /// What Spotify was asked since the last look.
        fn asked(&self) -> Vec<String> {
            std::mem::take(&mut *self.asked.lock().unwrap())
        }

        /// What the page was told since the last look.
        fn told(&self) -> String {
            std::mem::take(&mut *self.engine.scripts.lock().unwrap()).join("\n")
        }

        fn plays_file(&self, title: &str) -> bool {
            let told = self.told();
            told.contains("rustifyExternal.load(") && told.contains(&format!("\"title\":\"{title}\""))
        }
    }

    #[tokio::test]
    async fn a_mixed_list_goes_from_songs_to_the_file_and_on() {
        let stage = Stage::new().await;
        stage.play(&["a", "b", FILE, "c"], Some(0)).await;
        assert_eq!(stage.asked(), ["PUT /me/player/play a b"]);
        // The player still speaks of the song from before.
        stage.hear("old", 90_000).await;
        assert!(stage.engine.state().await.track.is_none());
        stage.hear("a", 100).await;
        assert_eq!(stage.engine.state().await.track.unwrap().uri, "a");
        assert!(!stage.told().contains("watch(\"a\")"), "b is still to come");
        stage.hear_with("b", 100, json!({ "left": 0 })).await;
        assert!(stage.told().contains("rustify.watch(\"b\")"));
        stage.say(json!({ "type": "turn", "uri": "b" })).await;
        assert!(stage.plays_file("Song"));
        assert!(stage.asked().is_empty(), "the file costs no request");
        // A second report of the same end changes nothing.
        stage.say(json!({ "type": "turn", "uri": "b" })).await;
        stage.file("state").await;
        let state = stage.engine.state().await;
        assert!(state.is_playing && state.track.unwrap().uri.ends_with(FILE));
        stage.file("ended").await;
        assert_eq!(stage.asked(), ["PUT /me/player/play c"]);
        stage.hear("c", 100).await;
        assert!(!stage.told().contains("watch(\"c\")"), "nothing comes after it");
        assert_eq!(stage.engine.upcoming(5).unwrap(), ("c".into(), Vec::new()));
    }

    /// The page was late: the player is past the end of its run already.
    #[tokio::test]
    async fn the_file_plays_even_when_the_end_of_the_song_was_missed() {
        for (uri, position, paused) in [("autoplayed", 500, false), ("a", 0, true)] {
            let stage = Stage::new().await;
            stage.play(&["a", FILE], Some(0)).await;
            stage.hear("a", 199_000).await;
            stage.told();
            stage.hear_with(uri, position, json!({ "paused": paused })).await;
            assert!(stage.plays_file("Song"), "{uri}");
        }
        // Paused by the listener near nothing: it stays.
        let stage = Stage::new().await;
        stage.play(&["a", FILE], Some(0)).await;
        stage.hear("a", 50_000).await;
        stage.hear_with("a", 50_100, json!({ "paused": true })).await;
        stage.hear_with("a", 0, json!({ "paused": true })).await;
        assert!(!stage.plays_file("Song"));
        assert!(!stage.engine.state().await.is_playing);
    }

    #[tokio::test]
    async fn shuffle_and_repeat_are_the_plans_and_not_the_players() {
        let stage = Stage::new().await;
        stage.play(&["a", "b", "c", FILE], Some(1)).await;
        stage.hear("b", 100).await;
        stage.asked();
        stage.told();
        stage.engine.shuffle(true).await.unwrap();
        assert!(stage.asked().is_empty());
        assert!(stage.told().contains("rustify.watch(\"b\")"), "the new order starts after this song");
        assert_eq!(stage.engine.upcoming(9).unwrap().1.len(), 3);
        stage.engine.repeat("context").await.unwrap();
        let state = stage.engine.state().await;
        assert!(state.shuffle && state.repeat == "context");
        // The player's own were on: they would mix up and repeat the run.
        stage.hear_with("b", 5_000, json!({ "shuffle": true, "repeat": 1 })).await;
        let mut asked = stage.asked();
        asked.sort();
        assert_eq!(asked, ["PUT /me/player/repeat?state=off", "PUT /me/player/shuffle?state=false"]);
        let state = stage.engine.state().await;
        assert!(state.shuffle && state.repeat == "context", "the listener's stay shown");
        // Another list gets them back.
        stage.engine.play(Some("spotify:playlist:x".into()), Vec::new(), None, false).await.unwrap();
        assert_eq!(stage.asked(), ["PUT /me/player/shuffle?state=true", "PUT /me/player/play"]);
        assert!(stage.engine.upcoming(1).is_none());
        *stage.engine.modes_sent.lock().unwrap() = None;
        stage.hear_with("x", 100, json!({ "shuffle": true })).await;
        assert_eq!(stage.asked(), ["PUT /me/player/repeat?state=context"]);
        stage.hear_with("x", 200, json!({ "shuffle": true, "repeat": 1 })).await;
        stage.hear_with("x", 300, json!({ "shuffle": false, "repeat": 0 })).await;
        assert!(!stage.engine.state().await.shuffle, "turned off elsewhere since");
    }

    #[tokio::test]
    async fn a_repeated_list_starts_over_after_its_last_file() {
        let stage = Stage::new().await;
        stage.engine.state.write().await.repeat = "context".into();
        stage.play(&["a", FILE], Some(1)).await;
        assert!(stage.plays_file("Song"));
        stage.file("state").await;
        stage.file("ended").await;
        assert_eq!(stage.asked(), ["PUT /me/player/play a"]);
        stage.hear("a", 10).await;
        assert!(stage.told().contains("rustify.watch(\"a\")"));
        // One song over and over, on whichever player it is.
        stage.engine.repeat("track").await.unwrap();
        assert_eq!(stage.asked(), ["PUT /me/player/repeat?state=track"]);
        stage.engine.next().await.unwrap();
        assert!(stage.plays_file("Song"));
        stage.file("state").await;
        stage.file("ended").await;
        assert!(stage.plays_file("Song"));
        // Without repeat the list ends here.
        stage.engine.repeat("off").await.unwrap();
        stage.file("state").await;
        stage.file("ended").await;
        assert!(!stage.plays_file("Song") && !stage.engine.state().await.is_playing);
    }

    #[tokio::test]
    async fn next_and_previous_cross_from_one_player_to_the_other() {
        let stage = Stage::new().await;
        stage.play(&["a", "b", FILE, "c"], Some(0)).await;
        stage.hear("a", 100).await;
        stage.told();
        stage.engine.next().await.unwrap();
        assert!(stage.told().contains("rustify.call(\"nextTrack\")"), "the player has b");
        stage.hear("b", 100).await;
        stage.engine.next().await.unwrap();
        assert!(stage.plays_file("Song"));
        stage.asked();
        stage.engine.prev().await.unwrap();
        assert_eq!(stage.asked(), ["PUT /me/player/play b"]);
        stage.hear("b", 100).await;
        stage.engine.next().await.unwrap();
        stage.engine.next().await.unwrap();
        assert_eq!(stage.asked(), ["PUT /me/player/play c"]);
        stage.hear("c", 60_000).await;
        stage.told();
        stage.engine.prev().await.unwrap();
        assert!(stage.told().contains("\"seek\",0"), "far into a song Previous restarts it");
    }

    /// A used-up quota refuses every song of Spotify's.
    #[tokio::test]
    async fn local_files_go_on_when_spotify_refuses() {
        let stage = Stage::new().await;
        stage.play(&[FILE, "a", "b", OTHER_FILE, "c"], Some(0)).await;
        stage.refuses.store(true, std::sync::atomic::Ordering::SeqCst);
        stage.file("state").await;
        stage.told();
        stage.file("ended").await;
        assert!(stage.plays_file("Other"));
        stage.file("state").await;
        stage.file("ended").await;
        assert!(!stage.engine.state().await.is_playing, "nothing is left that plays");
        // A song chosen by hand says so instead of playing another.
        let list = ["a", FILE].iter().map(|uri| Item::new(*uri, "")).collect();
        let plan = Plan::new(list, Some(0), false, None).unwrap();
        assert!(stage.engine.play_plan(plan, true).await.is_err());
        assert!(!stage.plays_file("Song"));
    }

    #[test]
    fn another_device_is_asked_now_and_then() {
        let track = NowPlaying { duration_ms: 100_000, ..now_playing(&json!({})) };
        let state = |position_ms, is_playing| PlayerState { position_ms, is_playing, track: Some(track.clone()), ..Default::default() };
        let after = |state: PlayerState, seconds| reckoned(&state, Duration::from_secs(seconds)).map(|state| state.position_ms);
        assert_eq!(after(state(10_000, true), 5), Some(15_000));
        assert_eq!(after(state(10_000, false), 5), Some(10_000));
        assert_eq!(after(state(10_000, true), 29), Some(39_000));
        assert_eq!(after(state(10_000, true), 30), None);
        assert_eq!(after(state(96_000, true), 5), None, "its next song plays by now");
    }

    #[tokio::test]
    async fn a_followed_device_is_known_by_name() {
        let stage = Stage::new().await;
        stage.engine.name_followed("phone", "My phone");
        assert_eq!(stage.engine.followed().await, None);
        stage.engine.set_remote(Some("phone".into())).await;
        assert_eq!(stage.engine.followed().await.as_deref(), Some("My phone"));
        stage.engine.set_remote(Some("tv".into())).await;
        assert_eq!(stage.engine.followed().await, None);
    }

    #[tokio::test]
    async fn a_file_that_is_gone_is_passed_over() {
        let stage = Stage::new().await;
        stage.play(&["a", "spotify:local:::Gone:1", "b"], Some(0)).await;
        stage.hear("a", 100).await;
        stage.asked();
        stage.say(json!({ "type": "turn", "uri": "a" })).await;
        assert_eq!(stage.asked(), ["PUT /me/player/play b"]);
    }

    #[tokio::test]
    async fn the_player_lets_go_and_a_phone_can_take_over() {
        let stage = Stage::new().await;
        stage.play(&["a", FILE, "b"], Some(0)).await;
        stage.hear("a", 100).await;
        stage.say(json!({ "type": "turn", "uri": "a" })).await;
        stage.told();
        stage.hear("a", 199_900).await;
        let told = stage.told();
        assert!(told.contains("rustify.call(\"pause\")") && !told.contains("rustifyExternal.stop"), "{told}");
        stage.engine.external.lock().unwrap().as_mut().unwrap().since -= LETTING_GO;
        stage.hear_with("z", 10, json!({ "context": "spotify:album:other" })).await;
        assert!(stage.told().contains("rustifyExternal.stop"));
        assert!(stage.engine.upcoming(1).is_none());

        stage.play(&["a", "b", FILE], Some(0)).await;
        stage.hear("a", 100).await;
        stage.hear_with("z", 10, json!({ "context": "spotify:album:other" })).await;
        assert!(stage.engine.upcoming(1).is_none());
        assert_eq!(stage.engine.state().await.track.unwrap().uri, "z");
    }

    #[tokio::test]
    async fn songs_queued_by_hand_play_before_the_file() {
        let stage = Stage::new().await;
        stage.play(&["a", FILE], Some(0)).await;
        stage.hear("a", 100).await;
        assert!(stage.told().contains("rustify.watch(\"a\")"));
        stage.engine.note_queued(&["q".into()]).await;
        assert!(stage.told().contains("rustify.watch(null)"));
        assert_eq!(stage.engine.upcoming(5).unwrap().1, ["q", FILE]);
        stage.hear("q", 100).await;
        assert!(stage.told().contains("rustify.watch(\"q\")"));
        stage.say(json!({ "type": "turn", "uri": "q" })).await;
        assert!(stage.plays_file("Song"));
    }

    #[tokio::test]
    async fn a_run_spotify_plays_nothing_of_is_passed() {
        let stage = Stage::new().await;
        stage.play(&["gone", "gone too", FILE], Some(0)).await;
        stage.engine.pass_silence();
        tokio::time::sleep(Duration::from_millis(60)).await;
        assert!(!stage.plays_file("Song"), "it may still start");
        stage.engine.planned(|active| active.starting = active.starting.map(|at| at - STARTING - LETTING_GO)).unwrap();
        stage.engine.pass_silence();
        tokio::time::sleep(Duration::from_millis(60)).await;
        assert!(stage.plays_file("Song"));
        // Paused before it started: that is no failure.
        stage.play(&["a", FILE], Some(0)).await;
        stage.engine.pause().await.unwrap();
        assert!(stage.engine.planned(|active| active.starting.is_none()).unwrap());
    }

    #[tokio::test]
    async fn a_file_playing_here_outlasts_an_idle_device_but_not_a_transfer() {
        let stage = Stage::new().await;
        stage.play(&[FILE, "a"], Some(0)).await;
        stage.engine.set_remote(Some("phone".into())).await;
        assert!(stage.engine.upcoming(1).is_some());
        stage.engine.hand_over().await;
        assert!(stage.engine.upcoming(1).is_none() && stage.engine.external_plugin().is_none());
    }

    /// Spotify plays the copy of a song that is licensed where one lives, and
    /// need not say which song it is for.
    #[tokio::test]
    async fn a_copy_of_the_song_counts_as_it() {
        let stage = Stage::new().await;
        stage.play(&["a", FILE], Some(0)).await;
        stage.hear("copy", 100).await;
        assert!(stage.engine.state().await.track.is_none(), "it may be the song from before");
        stage.engine.planned(|active| active.starting = active.starting.map(|at| at - COPY_GRACE)).unwrap();
        stage.hear("copy", 1_700).await;
        assert!(stage.told().contains("rustify.watch(\"copy\")"));
        stage.say(json!({ "type": "turn", "uri": "copy" })).await;
        assert!(stage.plays_file("Song"));
    }
}
