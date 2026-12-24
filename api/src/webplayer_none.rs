//! Stands in for the hidden player window where there is none to open, so
//! that the rest builds and its tests run on other systems than Windows.

use std::path::PathBuf;
use tokio::sync::mpsc::UnboundedSender;

pub const PAGE: &str = include_str!("webplayer.html");

pub struct WebPlayer;

impl WebPlayer {
    pub fn spawn(_url: String, _data_dir: PathBuf, _events: UnboundedSender<String>) -> anyhow::Result<Self> {
        anyhow::bail!("playback needs Windows")
    }

    pub fn eval(&self, _script: String) {}
}
