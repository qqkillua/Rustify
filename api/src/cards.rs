//! Artists as they were last seen, kept on disk. The card beside every song
//! would otherwise ask the Web API for the same artist again and again.

use crate::{config::Config, models::ArtistInfo};
use serde::{Deserialize, Serialize};
use std::{collections::HashMap, path::{Path, PathBuf}, time::{Duration, SystemTime, UNIX_EPOCH}};
use tokio::sync::Mutex;

/// A photo or a number of followers may be this old.
const FRESH: Duration = Duration::from_secs(7 * 24 * 3600);
/// How many are kept. The ones asked for longest ago go first.
const MOST: usize = 1000;

#[derive(Clone, Serialize, Deserialize)]
struct Kept {
    asked_at: u64,
    artist: ArtistInfo,
}

pub struct Cards {
    file: PathBuf,
    all: Mutex<Option<HashMap<String, Kept>>>,
}

impl Default for Cards {
    fn default() -> Self {
        Self::at(Config::data_dir().join("artists.json"))
    }
}

fn now() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_secs()).unwrap_or(0)
}

fn read(file: &Path) -> HashMap<String, Kept> {
    std::fs::read(file).ok().and_then(|raw| serde_json::from_slice(&raw).ok()).unwrap_or_default()
}

impl Cards {
    fn at(file: PathBuf) -> Self {
        Self { file, all: Mutex::new(None) }
    }

    /// The artist, and whether it is recent enough not to ask again.
    pub async fn get(&self, id: &str) -> Option<(ArtistInfo, bool)> {
        let mut all = self.all.lock().await;
        let kept = all.get_or_insert_with(|| read(&self.file)).get(id)?;
        Some((kept.artist.clone(), now().saturating_sub(kept.asked_at) < FRESH.as_secs()))
    }

    pub async fn put(&self, artist: ArtistInfo) {
        let mut all = self.all.lock().await;
        let cards = all.get_or_insert_with(|| read(&self.file));
        cards.insert(artist.id.clone(), Kept { asked_at: now(), artist });
        while cards.len() > MOST {
            let Some(oldest) = cards.iter().min_by_key(|(_, kept)| kept.asked_at).map(|(id, _)| id.clone()) else { break };
            cards.remove(&oldest);
        }
        let Ok(raw) = serde_json::to_vec(cards) else { return };
        // Still under the lock, so that an older set never lands on a newer one.
        let file = self.file.clone();
        let _ = tokio::task::spawn_blocking(move || {
            let temp = file.with_extension("tmp");
            if std::fs::write(&temp, raw).is_ok() {
                let _ = std::fs::rename(&temp, &file);
            }
        })
        .await;
    }

    pub async fn clear(&self) {
        *self.all.lock().await = Some(HashMap::new());
        let _ = tokio::fs::remove_file(&self.file).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn an_artist_is_known_after_a_restart() {
        let file = std::env::temp_dir().join("rustify-test-artists.json");
        let artist = |id: &str| ArtistInfo { id: id.into(), name: format!("Artist {id}"), ..Default::default() };
        let cards = Cards::at(file.clone());
        cards.clear().await;
        assert!(cards.get("a").await.is_none());
        cards.put(artist("a")).await;
        cards.put(artist("b")).await;
        let (seen, fresh) = Cards::at(file.clone()).get("a").await.expect("kept on disk");
        assert_eq!((seen.name.as_str(), fresh), ("Artist a", true));
        // An old one still shows when Spotify does not answer.
        let old = Kept { asked_at: now() - FRESH.as_secs() - 1, artist: artist("c") };
        cards.all.lock().await.as_mut().unwrap().insert("c".into(), old);
        assert!(!cards.get("c").await.unwrap().1);
        cards.clear().await;
        assert!(Cards::at(file).get("a").await.is_none());
    }
}
