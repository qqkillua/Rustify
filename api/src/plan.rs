//! The order of a list that mixes Spotify songs with files on this computer.
//!
//! Spotify's player skips local files, so such a list is played in runs: the
//! Spotify songs in a row go to Spotify's player together, each local file to
//! the page's own audio element, and the plan says what comes next.

/// The most songs handed to Spotify's player at once.
const RUN: usize = 500;
/// How many upcoming songs the queue shows.
pub const SHOWN: usize = 50;

#[derive(Debug, Clone, PartialEq)]
pub struct Item {
    pub uri: String,
    /// Lowercase title, to know a song Spotify plays under another id.
    pub name: String,
}

impl Item {
    pub fn new(uri: impl Into<String>, name: &str) -> Self {
        Self { uri: uri.into(), name: name.trim().to_lowercase() }
    }

    pub fn is_local(&self) -> bool {
        is_local(&self.uri)
    }
}

pub fn is_local(uri: &str) -> bool {
    uri.starts_with("spotify:local:")
}

/// What to start for the song the plan is at.
#[derive(Debug, Clone, PartialEq)]
pub enum Start {
    File(String),
    Songs(Vec<String>),
}

/// A song as Spotify's player reports it.
#[derive(Debug, Clone, Copy, Default)]
pub struct Heard<'a> {
    pub uri: &'a str,
    /// The song asked for, when Spotify plays another copy of it.
    pub linked: &'a str,
    pub name: &'a str,
}

#[derive(Debug, Clone)]
pub struct Plan {
    pub context: Option<String>,
    list: Vec<Item>,
    /// Places in `list`, in the order they play.
    order: Vec<usize>,
    at: usize,
    /// The run a player has: `order[begin..end]`.
    begin: usize,
    end: usize,
}

fn random(below: usize) -> usize {
    (uuid::Uuid::new_v4().as_u128() % below.max(1) as u128) as usize
}

fn mix(places: &mut [usize]) {
    for i in (1..places.len()).rev() {
        places.swap(i, random(i + 1));
    }
}

impl Plan {
    /// A plan for `list` from the song at `start`, or from its first one, a
    /// random one when shuffled. `None` for an empty list.
    pub fn new(list: Vec<Item>, start: Option<usize>, shuffled: bool, context: Option<String>) -> Option<Self> {
        if list.is_empty() || start.is_some_and(|start| start >= list.len()) {
            return None;
        }
        let mut plan = Self { context, order: (0..list.len()).collect(), list, at: 0, begin: 0, end: 0 };
        if shuffled {
            mix(&mut plan.order);
            if let Some(place) = start.and_then(|start| plan.order.iter().position(|i| *i == start)) {
                plan.order.swap(0, place);
            }
        } else {
            plan.at = start.unwrap_or(0);
        }
        plan.begin = plan.at;
        plan.end = plan.at + 1;
        Some(plan)
    }

    fn item(&self, at: usize) -> Option<&Item> {
        self.order.get(at).and_then(|i| self.list.get(*i))
    }

    pub fn current(&self) -> &Item {
        &self.list[self.order[self.at]]
    }

    pub fn len(&self) -> usize {
        self.order.len()
    }

    /// Takes the run at the current song and says what to start for it.
    pub fn start(&mut self) -> Start {
        self.begin = self.at;
        if self.current().is_local() {
            self.end = self.at + 1;
            return Start::File(self.current().uri.clone());
        }
        let songs: Vec<String> = (self.at..self.order.len())
            .map_while(|at| self.item(at).filter(|item| !item.is_local()))
            .take(RUN)
            .map(|item| item.uri.clone())
            .collect();
        self.end = self.at + songs.len();
        Start::Songs(songs)
    }

    /// Whether the player's run ends with the current song.
    pub fn ends_run(&self) -> bool {
        self.at + 1 >= self.end
    }

    pub fn starts_run(&self) -> bool {
        self.at == self.begin
    }

    /// Whether the plan has to start something after the player's run.
    pub fn more(&self, repeat: bool) -> bool {
        self.end < self.order.len() || repeat
    }

    /// Goes to the song after the current one. A list that repeats starts
    /// over, in a new order when shuffled. False at the end.
    pub fn step(&mut self, repeat: bool, shuffled: bool) -> bool {
        if self.at + 1 < self.order.len() {
            self.at += 1;
        } else if repeat {
            let last = self.order[self.at];
            self.order = (0..self.list.len()).collect();
            if shuffled {
                mix(&mut self.order);
                if self.order.len() > 1 && self.order[0] == last {
                    let other = 1 + random(self.order.len() - 1);
                    self.order.swap(0, other);
                }
            }
            self.at = 0;
        } else {
            return false;
        }
        self.begin = self.at;
        self.end = self.at + 1;
        true
    }

    /// Goes back to the song before the current one. False at the start.
    pub fn back(&mut self) -> bool {
        if self.at == 0 {
            return false;
        }
        self.at -= 1;
        self.begin = self.at;
        self.end = self.at + 1;
        true
    }

    /// Goes to the next local file, for when Spotify's songs cannot start.
    pub fn skip_to_file(&mut self, repeat: bool, shuffled: bool) -> bool {
        let file = |plan: &Self, from: usize| (from..plan.order.len()).find(|at| plan.item(*at).is_some_and(Item::is_local));
        let mut found = file(self, self.at + 1);
        if found.is_none() && repeat {
            self.at = self.order.len() - 1;
            self.step(true, shuffled);
            found = file(self, 0);
        }
        let Some(at) = found else { return false };
        self.at = at;
        self.begin = at;
        self.end = at + 1;
        true
    }

    /// Goes to the last song of the run, to go on after it.
    pub fn skip_run(&mut self) {
        self.at = self.end.max(self.at + 1) - 1;
    }

    /// Puts what comes after the current song in the other order. The run its
    /// player has is cut short here.
    pub fn shuffle(&mut self, on: bool) {
        let current = self.order[self.at];
        if on {
            let mut rest: Vec<usize> = (0..self.list.len()).filter(|i| *i != current).collect();
            mix(&mut rest);
            self.order = std::iter::once(current).chain(rest).collect();
            self.at = 0;
        } else {
            self.order = (0..self.list.len()).collect();
            self.at = current;
        }
        self.begin = self.at;
        self.end = self.at + 1;
    }

    fn is(&self, at: usize, heard: Heard) -> bool {
        self.item(at).is_some_and(|item| item.uri == heard.uri || (!heard.linked.is_empty() && item.uri == heard.linked))
    }

    fn sounds_like(&self, at: usize, heard: Heard) -> bool {
        let name = heard.name.trim().to_lowercase();
        self.item(at).is_some_and(|item| !name.is_empty() && item.name == name)
    }

    pub fn is_current(&self, heard: Heard) -> bool {
        self.is(self.at, heard) || self.sounds_like(self.at, heard)
    }

    /// Follows the player to a song of its run. False when the song is not in
    /// the run.
    pub fn follow(&mut self, heard: Heard) -> bool {
        let ahead = self.at..self.end;
        let behind = (self.begin..self.at).rev();
        let found = ahead
            .clone()
            .find(|at| self.is(*at, heard))
            .or_else(|| behind.clone().find(|at| self.is(*at, heard)))
            .or_else(|| ahead.clone().take(3).find(|at| self.sounds_like(*at, heard)))
            .or_else(|| behind.clone().take(2).find(|at| self.sounds_like(*at, heard)));
        if let Some(at) = found {
            self.at = at;
        }
        found.is_some()
    }

    /// The songs that play after the current one.
    pub fn upcoming(&self) -> impl Iterator<Item = &Item> {
        self.order.iter().skip(self.at + 1).filter_map(|i| self.list.get(*i))
    }

    /// Goes to the upcoming song that `uris` starts at, when they are the
    /// plan's own next songs: a click in the queue.
    pub fn jump(&mut self, uris: &[String]) -> bool {
        if uris.is_empty() {
            return false;
        }
        let found = (self.at + 1..self.order.len()).find(|at| {
            let next = (*at..self.order.len()).filter_map(|at| self.item(at)).map(|item| &item.uri);
            next.zip(uris).all(|(planned, asked)| planned == asked) && self.order.len() - at >= uris.len()
        });
        // One song may as well be asked for by itself. It counts as a click in
        // the queue only at the end of what the queue shows.
        let last = |at: usize| at + 1 == self.order.len() || at == self.at + SHOWN;
        let Some(at) = found.filter(|at| uris.len() > 1 || is_local(&uris[0]) || last(*at)) else {
            return false;
        };
        self.at = at;
        self.begin = at;
        self.end = at + 1;
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const FILE: &str = "spotify:local:Artist:Album:Song:200";

    fn list(uris: &[&str]) -> Vec<Item> {
        uris.iter().map(|uri| Item::new(if *uri == "FILE" { FILE } else { uri }, uri)).collect()
    }

    fn heard(uri: &str) -> Heard<'_> {
        Heard { uri, ..Default::default() }
    }

    fn whole(plan: &Plan) -> Vec<String> {
        let mut all: Vec<String> = std::iter::once(plan.current()).chain(plan.upcoming()).map(|item| item.uri.clone()).collect();
        all.sort();
        all
    }

    #[test]
    fn a_file_between_songs_gets_its_turn() {
        let mut plan = Plan::new(list(&["a", "b", "FILE", "c"]), None, false, None).unwrap();
        assert_eq!(plan.start(), Start::Songs(vec!["a".into(), "b".into()]));
        assert!(!plan.ends_run() && plan.more(false));
        assert!(plan.follow(heard("b")));
        assert!(plan.ends_run());
        assert!(plan.step(false, false));
        assert_eq!(plan.start(), Start::File(FILE.into()));
        assert!(plan.step(false, false));
        assert_eq!(plan.start(), Start::Songs(vec!["c".into()]));
        assert!(!plan.more(false), "Spotify's player ends the list itself");
        assert!(!plan.step(false, false));
    }

    #[test]
    fn a_list_starts_at_the_chosen_song_and_goes_back_before_it() {
        let mut plan = Plan::new(list(&["a", "FILE", "b", "c"]), Some(2), false, None).unwrap();
        assert_eq!(plan.start(), Start::Songs(vec!["b".into(), "c".into()]));
        assert!(plan.starts_run());
        assert!(plan.back());
        assert_eq!(plan.start(), Start::File(FILE.into()));
        assert!(plan.back() && !plan.back());
        assert!(Plan::new(list(&["a"]), Some(1), false, None).is_none());
        assert!(Plan::new(Vec::new(), None, true, None).is_none());
    }

    #[test]
    fn a_shuffled_list_starts_at_the_chosen_song_and_keeps_every_song() {
        let names: Vec<String> = (0..60).map(|i| format!("song{i}")).collect();
        let mut uris: Vec<&str> = names.iter().map(String::as_str).collect();
        uris.push("FILE");
        let plan = Plan::new(list(&uris), Some(7), true, None).unwrap();
        assert_eq!(plan.current().uri, "song7");
        let mut all: Vec<String> = list(&uris).into_iter().map(|item| item.uri).collect();
        let played: Vec<String> = plan.upcoming().map(|item| item.uri.clone()).collect();
        assert_ne!(played, all[1..], "not the list's order");
        all.sort();
        assert_eq!(whole(&plan), all);
    }

    #[test]
    fn shuffle_changes_what_comes_after_the_song_playing() {
        let names: Vec<String> = (0..40).map(|i| format!("song{i}")).collect();
        let uris: Vec<&str> = names.iter().map(String::as_str).chain(["FILE"]).collect();
        let mut plan = Plan::new(list(&uris), None, false, None).unwrap();
        plan.start();
        assert!(plan.follow(heard("song5")));
        plan.shuffle(true);
        assert_eq!(plan.current().uri, "song5");
        assert!(plan.ends_run() && plan.more(false), "its player has more, the plan does not wait for it");
        assert_eq!(whole(&plan).len(), 41);
        plan.shuffle(false);
        assert_eq!(plan.current().uri, "song5");
        assert_eq!(plan.upcoming().next().unwrap().uri, "song6");
        assert!(plan.back(), "the songs before it are back too");
        assert_eq!(plan.current().uri, "song4");
    }

    #[test]
    fn a_repeated_list_starts_over() {
        let mut plan = Plan::new(list(&["a", "FILE"]), Some(1), false, None).unwrap();
        plan.start();
        assert!(plan.more(true) && !plan.more(false));
        assert!(plan.step(true, false));
        assert_eq!(plan.current().uri, "a");
        let mut plan = Plan::new(list(&["a", "b", "c", "FILE"]), None, true, None).unwrap();
        for _ in 0..30 {
            while plan.step(false, true) {}
            let last = plan.current().uri.clone();
            assert!(plan.step(true, true));
            assert_ne!(plan.current().uri, last, "no song twice in a row");
            assert_eq!(whole(&plan).len(), 4);
        }
    }

    #[test]
    fn a_song_spotify_swaps_for_another_copy_is_still_followed() {
        let mut plan = Plan::new(vec![Item::new("a", "One"), Item::new("b", "Two "), Item::new("c", "Three")], None, false, None).unwrap();
        plan.start();
        assert!(plan.follow(Heard { uri: "x", linked: "b", name: "" }));
        assert_eq!(plan.current().uri, "b");
        assert!(plan.follow(Heard { uri: "y", linked: "", name: "THREE" }));
        assert_eq!(plan.current().uri, "c");
        assert!(!plan.follow(Heard { uri: "z", linked: "", name: "Other" }));
        assert_eq!(plan.current().uri, "c");
    }

    #[test]
    fn a_click_in_the_queue_goes_to_that_song() {
        let mut plan = Plan::new(list(&["a", "b", "FILE", "a", "c"]), None, false, None).unwrap();
        plan.start();
        assert!(!plan.jump(&["b".into(), "c".into()]), "another list");
        assert!(plan.jump(&["a".into(), "c".into()]));
        assert_eq!(plan.start(), Start::Songs(vec!["a".into(), "c".into()]));
        assert!(!plan.jump(&["b".into()]), "already played");
        assert!(plan.jump(&["c".into()]), "the end of the queue");
        let mut plan = Plan::new(list(&["a", "b", "FILE", "c"]), None, false, None).unwrap();
        assert!(!plan.jump(&["b".into()]), "b alone, not the list from b on");
        assert!(plan.jump(&[FILE.into()]));
    }

    #[test]
    fn files_still_play_when_spotify_refuses() {
        let mut plan = Plan::new(list(&["a", "b", "FILE", "c"]), None, false, None).unwrap();
        plan.start();
        assert!(plan.skip_to_file(false, false));
        assert_eq!(plan.start(), Start::File(FILE.into()));
        assert!(!plan.skip_to_file(false, false));
        assert!(plan.skip_to_file(true, false), "round again");
        assert_eq!(plan.start(), Start::File(FILE.into()));
    }

    #[test]
    fn a_long_run_goes_out_in_parts() {
        let names: Vec<String> = (0..RUN + 20).map(|i| format!("song{i}")).collect();
        let mut plan = Plan::new(list(&names.iter().map(String::as_str).collect::<Vec<_>>()), None, false, None).unwrap();
        let Start::Songs(first) = plan.start() else { panic!() };
        assert_eq!(first.len(), RUN);
        assert!(plan.more(false));
    }
}
