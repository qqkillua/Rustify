//! Lists as they were last seen, kept on disk. One opens at once, also after
//! a restart, while Spotify is asked what changed.

use crate::{collection::Collection, config::Config};
use serde::{Deserialize, Serialize};
use std::{path::PathBuf, time::{Duration, SystemTime, UNIX_EPOCH}};

/// How many lists are kept. The ones seen longest ago go first.
const MOST: usize = 80;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Kept {
    key: String,
    account: String,
    saved_at: u64,
    /// The playlist's revision when it was read, empty when not known.
    pub revision: String,
    pub page: Collection,
}

impl Kept {
    pub fn age(&self) -> Duration {
        Duration::from_secs(now().saturating_sub(self.saved_at))
    }
}

fn now() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_secs()).unwrap_or(0)
}

fn dir() -> PathBuf {
    Config::data_dir().join("pages")
}

fn path(key: &str) -> PathBuf {
    dir().join(format!("{}.json", key.replace(':', "-")))
}

pub async fn read(key: &str, account: &str) -> Option<Kept> {
    let raw = tokio::fs::read(path(key)).await.ok()?;
    let kept: Kept = serde_json::from_slice(&raw).ok()?;
    (kept.key == key && kept.account == account).then_some(kept)
}

pub async fn write(key: &str, account: &str, revision: String, page: Collection) {
    let kept = Kept { key: key.to_owned(), account: account.to_owned(), saved_at: now(), revision, page };
    let target = path(key);
    let _ = tokio::task::spawn_blocking(move || {
        let Ok(raw) = serde_json::to_vec(&kept) else { return };
        let _ = std::fs::create_dir_all(dir());
        let temp = target.with_extension("tmp");
        if std::fs::write(&temp, raw).is_ok() {
            let _ = std::fs::rename(&temp, &target);
        }
        prune(MOST);
    })
    .await;
}

fn prune(most: usize) {
    let mut files: Vec<(SystemTime, PathBuf)> = std::fs::read_dir(dir())
        .into_iter()
        .flatten()
        .flatten()
        .filter_map(|entry| Some((entry.metadata().ok()?.modified().ok()?, entry.path())))
        .collect();
    files.sort();
    let over = files.len().saturating_sub(most);
    for (_, path) in files.into_iter().take(over) {
        let _ = std::fs::remove_file(path);
    }
}

pub async fn forget(key: &str) {
    let _ = tokio::fs::remove_file(path(key)).await;
}

pub async fn clear() {
    let _ = tokio::fs::remove_dir_all(dir()).await;
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::collection::local_row;

    #[tokio::test]
    async fn a_list_opens_as_it_was_for_its_account_only() {
        let key = "playlist:kept";
        let page = Collection { id: "kept".into(), title: "Mine".into(), tracks: vec![local_row("spotify:local:::Song:1").unwrap()], ..Default::default() };
        write(key, "me", "5,ab".into(), page).await;
        let kept = read(key, "me").await.unwrap();
        assert_eq!((kept.page.title.as_str(), kept.page.tracks.len(), kept.revision.as_str()), ("Mine", 1, "5,ab"));
        assert!(kept.age() < Duration::from_secs(60));
        assert!(read(key, "someone else").await.is_none());
        forget(key).await;
        assert!(read(key, "me").await.is_none());
    }
}
