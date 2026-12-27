//! Marks the songs the user has added, in whatever list they show up.

use crate::{App, Store, TrackData, ctx::Ctx, models::Added, pages};
use slint::{ComponentHandle, Model, ModelRc};
use std::{cell::RefCell, collections::HashSet, time::{Duration, Instant}};

/// Pages opened one after another need not ask each time.
const APART: Duration = Duration::from_secs(30);

#[derive(Default)]
struct Known {
    liked: HashSet<String>,
    listed: HashSet<String>,
    asked: Option<Instant>,
    loaded: bool,
}

thread_local! {
    static KNOWN: RefCell<Known> = RefCell::default();
}

/// Whether a row gets the check. In a playlist of the user's own every song
/// is an added one, so there it stands for Liked Songs alone.
pub fn is(uri: &str, own: bool) -> bool {
    KNOWN.with(|k| {
        let known = k.borrow();
        known.liked.contains(uri) || (!own && uri.strip_prefix("spotify:track:").is_some_and(|id| known.listed.contains(id)))
    })
}

/// Until the first answer the service is asked again and again.
pub fn missing() -> bool {
    KNOWN.with(|k| !k.borrow().loaded)
}

/// Asks what is added, `now` when it has just changed.
pub fn refresh(ctx: &Ctx, now: bool) {
    let due = KNOWN.with(|k| {
        let mut known = k.borrow_mut();
        let due = now || known.asked.is_none_or(|at| at.elapsed() >= APART);
        if due {
            known.asked = Some(Instant::now());
        }
        due
    });
    if !due {
        return;
    }
    let c = ctx.clone();
    ctx.spawn(async move {
        match c.api.get_slow::<Added>("/added").await {
            Ok(added) => c.ui(move |app| set(app, added)),
            Err(e) => tracing::warn!("added songs: {e}"),
        }
    });
}

fn set(app: &App, added: Added) {
    KNOWN.with(|k| {
        let mut known = k.borrow_mut();
        known.liked = added.liked.into_iter().collect();
        known.listed = added.listed.into_iter().collect();
        known.loaded = true;
    });
    mark(app);
}

pub fn forget(app: &App) {
    KNOWN.with(|k| *k.borrow_mut() = Known::default());
    mark(app);
}

/// Brings every row on the pages up to date.
fn mark(app: &App) {
    let store = app.global::<Store>();
    let own = store.get_collection().owner_is_me;
    pages::mark_added(own);
    mark_rows(&store.get_tracks(), own);
    for rows in [store.get_artist_top(), store.get_search_tracks(), store.get_category_tracks(), store.get_profile_tracks(), store.get_history()] {
        mark_rows(&rows, false);
    }
}

fn mark_rows(rows: &ModelRc<TrackData>, own: bool) {
    for i in 0..rows.row_count() {
        if let Some(mut row) = rows.row_data(i) {
            let saved = is(&row.uri, own);
            if row.saved != saved {
                row.saved = saved;
                rows.set_row_data(i, row);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn own_playlists_mark_only_liked_songs() {
        KNOWN.with(|k| {
            let mut known = k.borrow_mut();
            known.liked = ["spotify:track:a", "spotify:local:x:y:z:1"].map(String::from).into();
            known.listed = ["b".to_owned()].into();
        });
        assert!(is("spotify:track:a", false) && is("spotify:track:a", true));
        assert!(is("spotify:local:x:y:z:1", true));
        assert!(is("spotify:track:b", false) && !is("spotify:track:b", true));
        assert!(!is("spotify:track:c", false));
    }
}
