//! What the user saved, as the library session lists it. The Web API answers
//! for one item at a time, and each answer spends its quota.

use std::{collections::{HashMap, HashSet}, time::{Duration, Instant}};
use tokio::sync::{Mutex, RwLock};

/// How long a list is taken as it is. What is saved here shows at once, and
/// what is saved on another device after this long.
const FRESH: Duration = Duration::from_secs(600);
/// How long a list still answers when Spotify does not.
const USABLE: Duration = Duration::from_secs(6 * 3600);
/// How long a change made here is held against a list that lacks it: one
/// asked for just before, or one that Spotify has not caught up on.
const SETTLING: Duration = Duration::from_secs(120);

type Lists = HashMap<&'static str, (Instant, HashSet<String>)>;

#[derive(Default)]
pub struct Saved {
    lists: RwLock<Lists>,
    changes: RwLock<HashMap<String, (Instant, bool)>>,
    turn: Mutex<()>,
}

/// The list that Spotify keeps `uri` in.
pub fn list_of(uri: &str) -> Option<&'static str> {
    match uri.split(':').nth(1)? {
        "track" | "album" | "local" => Some("collection"),
        "artist" => Some("artist"),
        "show" => Some("show"),
        "episode" => Some("listenlater"),
        _ => None,
    }
}

impl Saved {
    /// Whether `uri` is saved, `None` when that is not known. `load` reads a
    /// whole list, and runs only when the one at hand is too old.
    pub async fn has<F>(&self, uri: &str, load: impl FnOnce(&'static str) -> F) -> Option<bool>
    where
        F: Future<Output = anyhow::Result<Vec<String>>>,
    {
        self.read(list_of(uri)?, load, |all| all.contains(uri)).await
    }

    /// Every song of Liked Songs, files on this computer among them.
    pub async fn songs<F>(&self, load: impl FnOnce(&'static str) -> F) -> Option<Vec<String>>
    where
        F: Future<Output = anyhow::Result<Vec<String>>>,
    {
        let song = |uri: &&String| uri.starts_with("spotify:track:") || uri.starts_with("spotify:local:");
        self.read("collection", load, |all| all.iter().filter(song).cloned().collect()).await
    }

    async fn read<F, T>(&self, list: &'static str, load: impl FnOnce(&'static str) -> F, answer: impl Fn(&HashSet<String>) -> T) -> Option<T>
    where
        F: Future<Output = anyhow::Result<Vec<String>>>,
    {
        if let Some(found) = self.look(list, FRESH, &answer).await {
            return Some(found);
        }
        let _turn = self.turn.lock().await;
        if let Some(found) = self.look(list, FRESH, &answer).await {
            return Some(found);
        }
        match load(list).await {
            Ok(all) => {
                let mut all: HashSet<String> = all.into_iter().collect();
                let mut lists = self.lists.write().await;
                for (uri, (at, saved)) in self.changes.read().await.iter() {
                    if at.elapsed() < SETTLING && list_of(uri) == Some(list) {
                        put(&mut all, uri, *saved);
                    }
                }
                let found = answer(&all);
                lists.insert(list, (Instant::now(), all));
                Some(found)
            }
            Err(e) => {
                tracing::warn!("saved items: {e:#}");
                self.look(list, USABLE, &answer).await
            }
        }
    }

    async fn look<T>(&self, list: &str, within: Duration, answer: impl Fn(&HashSet<String>) -> T) -> Option<T> {
        self.lists.read().await.get(list).filter(|(at, _)| at.elapsed() < within).map(|(_, all)| answer(all))
    }

    /// `uri` was saved here, or taken out.
    pub async fn changed(&self, uri: &str, saved: bool) {
        let mut lists = self.lists.write().await;
        let mut changes = self.changes.write().await;
        changes.retain(|_, (at, _)| at.elapsed() < SETTLING);
        changes.insert(uri.to_owned(), (Instant::now(), saved));
        if let Some((_, all)) = list_of(uri).and_then(|list| lists.get_mut(list)) {
            put(all, uri, saved);
        }
    }

    pub async fn clear(&self) {
        self.lists.write().await.clear();
        self.changes.write().await.clear();
    }
}

fn put(all: &mut HashSet<String>, uri: &str, saved: bool) {
    if saved {
        all.insert(uri.to_owned());
    } else {
        all.remove(uri);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicU32, Ordering};

    fn liked(songs: &[&str]) -> anyhow::Result<Vec<String>> {
        Ok(songs.iter().map(|song| format!("spotify:track:{song}")).collect())
    }

    #[tokio::test]
    async fn one_look_answers_for_every_song() {
        let (saved, looks) = (Saved::default(), AtomicU32::new(0));
        let look = async |list: &'static str| {
            looks.fetch_add(1, Ordering::SeqCst);
            assert_eq!(list, "collection");
            liked(&["a", "b"])
        };
        assert_eq!(saved.has("spotify:track:a", look).await, Some(true));
        assert_eq!(saved.has("spotify:track:b", look).await, Some(true));
        assert_eq!(saved.has("spotify:track:c", look).await, Some(false));
        assert_eq!(looks.load(Ordering::SeqCst), 1);
        assert_eq!(saved.has("spotify:playlist:x", look).await, None, "kept elsewhere");
    }

    #[tokio::test]
    async fn a_like_shows_at_once_and_outlives_a_late_list() {
        let saved = Saved::default();
        assert_eq!(saved.has("spotify:track:a", async |_| liked(&["a"])).await, Some(true));
        saved.changed("spotify:track:a", false).await;
        saved.changed("spotify:track:b", true).await;
        let unused = async |_: &'static str| -> anyhow::Result<Vec<String>> { panic!("no need to look") };
        assert_eq!(saved.has("spotify:track:a", unused).await, Some(false));
        assert_eq!(saved.has("spotify:track:b", unused).await, Some(true));
        // The next list was made before Spotify heard of either.
        saved.lists.write().await.clear();
        assert_eq!(saved.has("spotify:track:a", async |_| liked(&["a"])).await, Some(false));
        assert_eq!(saved.has("spotify:track:b", unused).await, Some(true));
    }

    #[tokio::test]
    async fn not_known_is_not_the_same_as_not_saved() {
        let saved = Saved::default();
        assert_eq!(saved.has("spotify:artist:a", async |_| Err(anyhow::anyhow!("offline"))).await, None);
        assert_eq!(saved.has("spotify:artist:a", async |_| Ok(Vec::new())).await, Some(false));
    }
}
