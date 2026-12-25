//! Words that Spotify does not have. Those of a local file come from a `.lrc`
//! file of the same name beside it or from its own tags, and those of any
//! other song from [LRCLIB](https://lrclib.net), a free collection that needs
//! no account.

use crate::{extras::{LyricLine, Lyrics}, local::LocalTrack, models::NowPlaying};
use lofty::{config::ParseOptions, file::{AudioFile, FileType, TaggedFileExt}, id3::v2::{Frame, SynchronizedTextFrame, TimestampFormat}, mpeg::MpegFile, tag::ItemKey};
use serde::Deserialize;
use std::{collections::HashMap, path::Path, time::{Duration, Instant}};
use tokio::sync::Mutex;

const LRCLIB: &str = "https://lrclib.net/api";
/// LRCLIB asks programs to say who they are.
const AGENT: &str = concat!("Rustify/", env!("CARGO_PKG_VERSION"), " (https://github.com/qqkillua/Rustify)");
const MAX_FILE: u64 = 1024 * 1024;
const MAX_LINES: usize = 3000;
/// Timed words of a recording this much longer or shorter would run off.
const DRIFT: f64 = 3.0;
/// Above this it is another recording altogether.
const OTHER: f64 = 90.0;
/// Spotify knows its songs by their exact names. A bigger difference is
/// another song of that name.
const OTHER_EXACT: f64 = 15.0;
/// A pause shorter than this is not worth a line of its own.
const PAUSE: u64 = 4000;
/// How long a song that LRCLIB does not have is not looked for again.
const MISSED: Duration = Duration::from_secs(3600);
const MOST: usize = 200;

/// `mm:ss`, `mm:ss.xx` or `mm:ss:xx` in milliseconds.
fn stamp(text: &str) -> Option<u64> {
    let (minutes, rest) = text.trim().split_once(':')?;
    let (seconds, part) = rest.split_once(['.', ':', ',']).unwrap_or((rest, "0"));
    let digits = |t: &str| (!t.is_empty() && t.len() <= 4 && t.bytes().all(|b| b.is_ascii_digit())).then(|| t.parse::<u64>().ok()).flatten();
    let part: u64 = digits(&format!("{:0<3}", part.get(..part.len().min(3))?))?;
    Some(digits(minutes)? * 60_000 + digits(seconds)? * 1000 + part)
}

/// The text without the `<mm:ss.xx>` marks of single words.
fn without_word_stamps(text: &str) -> String {
    let mut out = String::new();
    let mut rest = text;
    while let Some(at) = rest.find('<') {
        out.push_str(&rest[..at]);
        let inside = &rest[at + 1..];
        match inside.find('>').filter(|end| stamp(&inside[..*end]).is_some()) {
            Some(end) => rest = &inside[end + 1..],
            None => {
                out.push('<');
                rest = inside;
            }
        }
    }
    out.push_str(rest);
    out.split_whitespace().collect::<Vec<_>>().join(" ")
}

/// Words with or without times, as a `.lrc` file or a tag holds them.
pub fn parse(text: &str) -> Option<Lyrics> {
    let mut timed: Vec<(u64, String)> = Vec::new();
    let mut plain: Vec<String> = Vec::new();
    let mut offset: i64 = 0;
    for line in text.split(['\n', '\r']).take(MAX_LINES * 2) {
        let mut rest = line.trim_start_matches('\u{feff}').trim();
        let mut at = Vec::new();
        let mut header = false;
        while let Some((inside, after)) = rest.strip_prefix('[').and_then(|r| r.split_once(']')) {
            if let Some(ms) = stamp(inside) {
                at.push(ms);
            } else if at.is_empty()
                && let Some((key, value)) = inside.split_once(':')
                && key.len() <= 10
                && key.bytes().all(|b| b.is_ascii_alphabetic() || b == b'#') {
                    if key.eq_ignore_ascii_case("offset") {
                        offset = value.trim().parse().unwrap_or(0);
                    }
                    header = true;
            } else {
                break;
            }
            rest = after.trim_start();
        }
        let words = without_word_stamps(rest);
        if at.is_empty() {
            if !header && !words.is_empty() {
                plain.push(words);
            }
        } else {
            timed.extend(at.into_iter().map(|ms| (ms, words.clone())));
        }
    }
    if timed.is_empty() {
        return untimed(plain);
    }
    for (ms, _) in &mut timed {
        *ms = ms.saturating_add_signed(-offset);
    }
    Some(Lyrics { synced: true, lines: arrange(timed)?, background: String::new(), provider: String::new() })
}

fn untimed(lines: Vec<String>) -> Option<Lyrics> {
    let lines: Vec<LyricLine> = lines.into_iter().take(MAX_LINES).map(|text| LyricLine { start_ms: 0, text }).collect();
    (!lines.is_empty()).then(|| Lyrics { synced: false, lines, background: String::new(), provider: String::new() })
}

/// Lines in order of time. Those of one moment, such as a line and its
/// translation, are shown together.
fn arrange(mut timed: Vec<(u64, String)>) -> Option<Vec<LyricLine>> {
    timed.sort_by_key(|(ms, _)| *ms);
    let mut lines: Vec<LyricLine> = Vec::new();
    for (start_ms, text) in timed.into_iter().take(MAX_LINES) {
        match lines.last_mut() {
            Some(last) if last.start_ms == start_ms => {
                if last.text.is_empty() {
                    last.text = text;
                } else if !text.is_empty() {
                    last.text.push('\n');
                    last.text.push_str(&text);
                }
            }
            _ => lines.push(LyricLine { start_ms, text }),
        }
    }
    let next: Vec<Option<u64>> = lines.iter().skip(1).map(|line| Some(line.start_ms)).chain([None]).collect();
    let mut next = next.into_iter();
    lines.retain(|line| {
        let next = next.next().flatten();
        !line.text.is_empty() || next.is_some_and(|next| next - line.start_ms >= PAUSE)
    });
    lines.iter().any(|line| !line.text.is_empty()).then_some(lines)
}

/// A `.lrc` file is often not UTF-8: old Russian ones are Windows-1251, and
/// Japanese ones Shift JIS.
fn decode(raw: &[u8]) -> String {
    if let Some((encoding, _)) = encoding_rs::Encoding::for_bom(raw) {
        return encoding.decode(raw).0.into_owned();
    }
    if let Ok(text) = std::str::from_utf8(raw) {
        return text.to_owned();
    }
    let (japanese, _, broken) = encoding_rs::SHIFT_JIS.decode(raw);
    if !broken && japanese.chars().any(|c| ('\u{3041}'..='\u{30fa}').contains(&c)) {
        return japanese.into_owned();
    }
    encoding_rs::WINDOWS_1251.decode(raw).0.into_owned()
}

fn beside(path: &Path) -> Option<Lyrics> {
    let named = path.with_extension("lrc");
    let mut whole = path.as_os_str().to_owned();
    whole.push(".lrc");
    [named, whole.into()].into_iter().find_map(|file| {
        let size = std::fs::metadata(&file).ok().filter(|meta| meta.is_file())?.len();
        (size <= MAX_FILE).then(|| std::fs::read(&file).ok()).flatten().and_then(|raw| parse(&decode(&raw)))
    })
}

fn tagged(path: &Path) -> Option<Lyrics> {
    let file = lofty::read_from_path(path).ok()?;
    if file.file_type() == FileType::Mpeg
        && let Some(found) = timed_frame(path) {
            return Some(found);
        }
    let found: Vec<Lyrics> = file
        .tags()
        .iter()
        .flat_map(|tag| [ItemKey::Lyrics, ItemKey::UnsyncLyrics].into_iter().flat_map(|key| tag.get_strings(key).map(str::to_owned).collect::<Vec<_>>()))
        .filter_map(|text| parse(&text))
        .collect();
    found.iter().find(|words| words.synced).or(found.first()).cloned()
}

/// Words with times of their own frame in an mp3.
fn timed_frame(path: &Path) -> Option<Lyrics> {
    let mut file = std::fs::File::open(path).ok()?;
    let mpeg = MpegFile::read_from(&mut file, ParseOptions::new().read_properties(false).read_cover_art(false)).ok()?;
    mpeg.id3v2()?.into_iter().find_map(|frame| {
        let Frame::Binary(raw) = frame else { return None };
        if raw.id().as_str() != "SYLT" {
            return None;
        }
        let words = SynchronizedTextFrame::parse(&raw.data, raw.flags()).ok().filter(|words| words.timestamp_format == TimestampFormat::MS)?;
        // Some programs write one frame part for each syllable, with a line
        // break where a line starts.
        let broken = words.content.iter().skip(1).any(|(_, text)| text.starts_with(['\n', '\r']));
        let mut lines: Vec<(u64, String)> = Vec::new();
        for (ms, text) in &words.content {
            match lines.last_mut() {
                Some((_, line)) if broken && !text.starts_with(['\n', '\r']) => line.push_str(text),
                _ => lines.push((u64::from(*ms), text.trim_start().to_owned())),
            }
        }
        let lines = lines.into_iter().map(|(ms, text)| (ms, text.trim().to_owned())).collect();
        Some(Lyrics { synced: true, lines: arrange(lines)?, background: String::new(), provider: String::new() })
    })
}

/// The words the song brings itself.
pub fn own(path: &Path) -> Option<Lyrics> {
    beside(path).or_else(|| tagged(path))
}

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase", default)]
struct Record {
    track_name: Option<String>,
    artist_name: Option<String>,
    duration: Option<f64>,
    synced_lyrics: Option<String>,
    plain_lyrics: Option<String>,
}

fn norm(text: &str) -> String {
    text.chars().filter(|c| c.is_alphanumeric()).flat_map(char::to_lowercase).collect()
}

/// A title without what stands in brackets or after a bar.
fn short(title: &str) -> &str {
    let end = title.char_indices().skip(1).find(|(_, c)| "([{|【（「『".contains(*c)).map_or(title.len(), |(at, _)| at);
    title[..end].trim()
}

/// The words to search by when a file says no artist.
fn loose(title: &str) -> String {
    const NOISE: [&str; 14] =
        ["cover", "covered", "by", "official", "video", "audio", "music", "mv", "lyrics", "lyric", "hd", "hq", "feat", "ft"];
    title
        .split(|c: char| !c.is_alphanumeric() && c != '\'')
        .filter(|word| !word.is_empty() && !NOISE.contains(&word.to_lowercase().as_str()))
        .collect::<Vec<_>>()
        .join(" ")
}

/// What a file is known by.
struct Song<'a> {
    title: &'a str,
    artist: &'a str,
    album: &'a str,
    seconds: f64,
    /// All that its tags and its name say.
    known: String,
    /// The title is the title, with nothing else in it.
    exact: bool,
}

impl<'a> Song<'a> {
    fn of(track: &'a LocalTrack) -> Self {
        let stem = track.path.file_stem().and_then(|stem| stem.to_str()).unwrap_or_default();
        Self {
            title: &track.title,
            artist: &track.artist,
            album: &track.album,
            seconds: f64::from(track.duration_ms) / 1000.0,
            known: norm(&format!("{} {} {stem}", track.title, track.artist)),
            exact: false,
        }
    }

    fn of_spotify(track: &'a NowPlaying) -> Self {
        let artists: Vec<&str> = track.artists.iter().map(|artist| artist.name.as_str()).collect();
        Self {
            title: &track.name,
            artist: artists.first().copied().unwrap_or_default(),
            album: &track.album,
            seconds: f64::from(track.duration_ms) / 1000.0,
            known: norm(&artists.join(" ")),
            exact: true,
        }
    }

    /// The words of `record` if it is this song, and how far its length is
    /// off. Another recording of it gives the words without their times.
    fn words(&self, record: &Record) -> Option<(f64, Lyrics)> {
        let full = record.track_name.as_deref()?;
        let title = norm(short(full));
        let named = norm(full) == norm(self.title)
            || (!title.is_empty() && title == norm(short(self.title)))
            || (!self.exact && title.chars().count() >= 2 && self.known.contains(&title));
        let artist = record.artist_name.as_deref()?;
        let by = [artist].into_iter().chain(artist.split([',', ';', '&', '/', '、'])).chain(artist.split(" feat")).map(norm).any(|artist| !artist.is_empty() && self.known.contains(&artist));
        let mine = norm(self.artist);
        let by = by || (mine.chars().count() >= 2 && norm(artist).contains(&mine));
        if !named || !by {
            return None;
        }
        let drift = record.duration.filter(|d| *d > 0.0 && self.seconds > 0.0).map(|d| (d - self.seconds).abs());
        let off = drift.unwrap_or(DRIFT + 1.0);
        if off > if self.exact { OTHER_EXACT } else { OTHER } {
            return None;
        }
        let timed = record.synced_lyrics.as_deref().and_then(parse).filter(|words| words.synced);
        let words = match timed {
            Some(words) if off <= DRIFT => words,
            timed => record
                .plain_lyrics
                .as_deref()
                .and_then(parse)
                .filter(|words| !words.synced)
                .or_else(|| untimed(timed?.lines.into_iter().map(|line| line.text).filter(|text| !text.is_empty()).collect()))?,
        };
        Some((off, Lyrics { provider: "LRCLIB".into(), ..words }))
    }
}

/// Looks songs up in LRCLIB, each one once.
pub struct Finder {
    http: reqwest::Client,
    base: String,
    seen: Mutex<HashMap<String, (Instant, Option<Lyrics>)>>,
}

impl Default for Finder {
    fn default() -> Self {
        Self::at(LRCLIB)
    }
}

impl Finder {
    fn at(base: &str) -> Self {
        let http = reqwest::Client::builder().user_agent(AGENT).timeout(Duration::from_secs(12)).build().unwrap_or_default();
        Self { http, base: base.into(), seen: Default::default() }
    }

    pub async fn find(&self, track: &LocalTrack) -> anyhow::Result<Option<Lyrics>> {
        self.look(&track.uri, Song::of(track)).await
    }

    pub async fn find_spotify(&self, track: &NowPlaying) -> anyhow::Result<Option<Lyrics>> {
        self.look(&track.uri, Song::of_spotify(track)).await
    }

    async fn look(&self, uri: &str, song: Song<'_>) -> anyhow::Result<Option<Lyrics>> {
        if let Some((at, found)) = self.seen.lock().await.get(uri)
            && (found.is_some() || at.elapsed() < MISSED) {
                return Ok(found.clone());
            }
        let found = self.search(&song).await?;
        let mut seen = self.seen.lock().await;
        if seen.len() >= MOST {
            seen.clear();
        }
        seen.insert(uri.to_owned(), (Instant::now(), found.clone()));
        Ok(found)
    }

    async fn search(&self, song: &Song<'_>) -> anyhow::Result<Option<Lyrics>> {
        let mut second = None;
        if !song.artist.is_empty() {
            let seconds = format!("{:.0}", song.seconds);
            let mut exact = vec![("track_name", song.title), ("artist_name", song.artist), ("duration", seconds.as_str())];
            if !song.album.is_empty() {
                exact.push(("album_name", song.album));
            }
            let record: Option<Record> = self.ask("/get", &exact).await?;
            match record.and_then(|record| song.words(&record)) {
                Some((_, words)) if words.synced => return Ok(Some(words)),
                other => second = other.map(|(_, words)| words),
            }
        }
        let query = loose(&format!("{} {}", song.artist, short(song.title)));
        let whole = loose(&format!("{} {}", song.artist, song.title));
        let mut queries = vec![query];
        if !queries.contains(&whole) {
            queries.push(whole);
        }
        for query in queries.iter().filter(|query| !query.is_empty()) {
            let records: Vec<Record> = self.ask("/search", &[("q", query.as_str())]).await?.unwrap_or_default();
            let best = records
                .iter()
                .filter_map(|record| song.words(record))
                .min_by(|a, b| (!a.1.synced, a.0).partial_cmp(&(!b.1.synced, b.0)).unwrap_or(std::cmp::Ordering::Equal));
            match best {
                Some((_, words)) if words.synced => return Ok(Some(words)),
                Some((_, words)) => second = second.or(Some(words)),
                None => {}
            }
        }
        Ok(second)
    }

    /// `None` when LRCLIB has nothing by that name.
    async fn ask<T: serde::de::DeserializeOwned>(&self, path: &str, query: &[(&str, &str)]) -> anyhow::Result<Option<T>> {
        let url = reqwest::Url::parse_with_params(&format!("{}{path}", self.base), query)?;
        let answer = self.http.get(url).send().await.map_err(reqwest::Error::without_url)?;
        if matches!(answer.status().as_u16(), 400 | 404) {
            return Ok(None);
        }
        Ok(Some(answer.error_for_status().map_err(reqwest::Error::without_url)?.json().await.map_err(reqwest::Error::without_url)?))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use lofty::{TextEncoding, config::WriteOptions, id3::v2::{BinaryFrame, FrameId, Id3v2Tag, SyncTextContentType, UnsynchronizedTextFrame}, tag::TagExt};
    use std::path::PathBuf;

    fn lines(words: &Lyrics) -> Vec<(u64, &str)> {
        words.lines.iter().map(|line| (line.start_ms, line.text.as_str())).collect()
    }

    #[test]
    fn timed_words_are_read() {
        let words = parse("\u{feff}[ar:Someone]\r\n[offset:+500]\r\n[00:12.50]First\r\n[00:12.50]Translated\r\n[01:02.3][00:20.00]Again <00:20.50>and <00:21.00>again\r\n").unwrap();
        assert!(words.synced);
        assert_eq!(lines(&words), [(12_000, "First\nTranslated"), (19_500, "Again and again"), (61_800, "Again and again")]);
    }

    #[test]
    fn only_long_pauses_are_shown() {
        let words = parse("[00:01.00]One\n[00:03.00]\n[00:04.00]Two\n[00:06.00]\n[00:20.00]Three\n[00:25.00]").unwrap();
        assert_eq!(lines(&words), [(1000, "One"), (4000, "Two"), (6000, ""), (20_000, "Three")]);
    }

    #[test]
    fn words_without_times_are_shown_as_they_are() {
        let words = parse("[Chorus]\nOne <3\n\nTwo\n").unwrap();
        assert!(!words.synced);
        assert_eq!(lines(&words), [(0, "[Chorus]"), (0, "One <3"), (0, "Two")]);
        assert!(parse("[ar:Someone]\n\n").is_none());
        assert!(parse("[00:01.00]\n[00:09.00]\n").is_none());
    }

    #[test]
    fn old_files_keep_their_letters() {
        let russian = encoding_rs::WINDOWS_1251.encode("[00:01.00]Кукла без лица").0;
        assert_eq!(decode(&russian), "[00:01.00]Кукла без лица");
        let japanese = encoding_rs::SHIFT_JIS.encode("[00:01.00]からくりピエロ").0;
        assert_eq!(decode(&japanese), "[00:01.00]からくりピエロ");
        let wide: Vec<u8> = [0xff, 0xfe].into_iter().chain("Кукла".encode_utf16().flat_map(u16::to_le_bytes)).collect();
        assert_eq!(decode(&wide), "Кукла");
    }

    /// An mp3 of silence.
    fn mp3(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join("rustify-test-words");
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join(name);
        let mut frame = vec![0u8; 417];
        frame[..4].copy_from_slice(&[0xff, 0xfb, 0x90, 0x00]);
        std::fs::write(&path, frame.repeat(20)).unwrap();
        let _ = std::fs::remove_file(path.with_extension("lrc"));
        path
    }

    #[test]
    fn a_file_brings_its_words() {
        let path = mp3("song.mp3");
        assert!(own(&path).is_none());
        let mut tag = Id3v2Tag::new();
        tag.insert(Frame::UnsynchronizedText(UnsynchronizedTextFrame::new(TextEncoding::UTF8, *b"eng", String::new(), "Слова\nпесни".to_owned())));
        tag.save_to_path(&path, WriteOptions::default()).unwrap();
        assert_eq!(lines(&own(&path).unwrap()), [(0, "Слова"), (0, "песни")]);

        let timed = SynchronizedTextFrame::new(TextEncoding::UTF8, *b"eng", TimestampFormat::MS, SyncTextContentType::Lyrics, None, vec![(1000, "Раз".to_owned()), (2500, "\nДва".to_owned())]);
        tag.insert(Frame::Binary(BinaryFrame::new(FrameId::new("SYLT").unwrap(), timed.as_bytes(WriteOptions::default()).unwrap())));
        tag.save_to_path(&path, WriteOptions::default()).unwrap();
        let words = own(&path).unwrap();
        assert!(words.synced);
        assert_eq!(lines(&words), [(1000, "Раз"), (2500, "Два")]);

        std::fs::write(path.with_extension("lrc"), "[00:03.00]Рядом").unwrap();
        assert_eq!(lines(&own(&path).unwrap()), [(3000, "Рядом")]);
    }

    fn track(title: &str, artist: &str, seconds: u32) -> LocalTrack {
        LocalTrack {
            id: String::new(),
            uri: crate::local::local_uri(artist, "", title, seconds * 1000),
            title: title.into(),
            artist: artist.into(),
            album: String::new(),
            duration_ms: seconds * 1000,
            path: format!("/music/{title}.mp3").into(),
            token: String::new(),
            modified: 0,
            size: 0,
            art: false,
        }
    }

    /// An LRCLIB that notes what it is asked.
    async fn lrclib() -> (Finder, std::sync::Arc<std::sync::Mutex<Vec<String>>>) {
        let asked = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let notes = asked.clone();
        let answer = move |uri: axum::http::Uri| async move {
            let query: HashMap<String, String> = url::form_urlencoded::parse(uri.query().unwrap_or_default().as_bytes()).into_owned().collect();
            let what = query.get("q").or(query.get("track_name")).cloned().unwrap_or_default();
            notes.lock().unwrap().push(format!("{} {what}", uri.path()));
            let song = |artist: &str, title: &str, duration: f64| {
                serde_json::json!({ "id": 1, "trackName": title, "artistName": artist, "albumName": "", "duration": duration, "instrumental": false,
                    "plainLyrics": "One\nTwo", "syncedLyrics": "[00:01.00]One\n[00:02.00]Two" })
            };
            match uri.path() {
                "/get" if what == "Known" => Ok(axum::Json(song("Band", "Known", 200.0))),
                "/get" => Err(axum::http::StatusCode::NOT_FOUND),
                _ if what.contains("Broken") => Err(axum::http::StatusCode::SERVICE_UNAVAILABLE),
                _ => Ok(axum::Json(serde_json::json!([song("Other", "Doll", 180.0), song("Raon", "Doll", 240.0), song("Raon", "Doll", 181.0)]))),
            }
        };
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, axum::Router::new().fallback(answer)).await });
        (Finder::at(&base), asked)
    }

    #[tokio::test]
    async fn the_right_song_is_found_once() {
        let (finder, asked) = lrclib().await;
        assert!(finder.find(&track("Known", "Band", 200)).await.unwrap().unwrap().synced);
        assert_eq!(std::mem::take(&mut *asked.lock().unwrap()), ["/get Known"]);
        // The file names no artist, only its title does.
        let cover = track("Doll (Ningyou) | Raon cover", "", 180);
        let words = finder.find(&cover).await.unwrap().unwrap();
        assert!(words.synced);
        assert_eq!(words.provider, "LRCLIB");
        assert_eq!(std::mem::take(&mut *asked.lock().unwrap()), ["/search Doll"]);
        assert!(finder.find(&cover).await.unwrap().is_some());
        assert!(asked.lock().unwrap().is_empty(), "known by now");
    }

    fn on_spotify(title: &str, artists: &[&str], seconds: u32) -> NowPlaying {
        NowPlaying {
            id: "x".into(),
            uri: format!("spotify:track:{title}{artists:?}{seconds}"),
            name: title.into(),
            artists: artists.iter().map(|name| crate::models::ArtistRef { name: (*name).into(), id: String::new() }).collect(),
            album: String::new(),
            album_id: String::new(),
            image_small: None,
            image_large: None,
            duration_ms: seconds * 1000,
            explicit: false,
        }
    }

    #[tokio::test]
    async fn a_song_of_spotify_has_to_fit_better() {
        let (finder, _) = lrclib().await;
        assert!(finder.find_spotify(&on_spotify("Doll", &["Raon", "Guest"], 180)).await.unwrap().unwrap().synced);
        assert!(finder.find_spotify(&on_spotify("Doll (feat. Guest)", &["Raon"], 180)).await.unwrap().unwrap().synced);
        assert!(finder.find_spotify(&on_spotify("Doll House", &["Raon"], 180)).await.unwrap().is_none(), "another title");
        assert!(finder.find_spotify(&on_spotify("Doll", &["Raon"], 210)).await.unwrap().is_none(), "another recording");
        assert!(finder.find_spotify(&on_spotify("Doll", &["Nobody"], 180)).await.unwrap().is_none());
    }

    #[tokio::test]
    async fn times_of_another_recording_are_left_out() {
        let (finder, _) = lrclib().await;
        let words = finder.find(&track("Doll", "Raon", 210)).await.unwrap().unwrap();
        assert!(!words.synced);
        assert_eq!(lines(&words), [(0, "One"), (0, "Two")]);
        assert!(finder.find(&track("Doll", "Nobody", 180)).await.unwrap().is_none(), "another singer's song");
        assert!(finder.find(&track("Broken", "", 180)).await.is_err(), "asked again next time");
    }
}
