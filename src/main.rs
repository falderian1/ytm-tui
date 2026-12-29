//! Terminal frontend for the ytm-rs backend.
#![allow(dead_code, unused_imports)]

// First: its tr! is used everywhere after.
#[macro_use]
mod i18n;
mod audio;
mod backend;
mod cache;
mod destination;
mod hls;
mod innertube;
mod jsc;
mod link;
mod locale;
mod login;
mod lyrics;
mod lyrics_cache;
mod model;
mod mp3;
mod opus;
mod mp4;
mod node;
mod httpx;
mod quality;
mod strings;
mod stream;
mod turnstile;
mod github;
mod vault;
mod webmusic;
mod ytdlp;
mod ytm;
mod ytmapi;
mod text;
mod tui;

use std::sync::Arc;

use crossbeam_channel::unbounded;

fn main() {
    let data_dir = data_dir();
    let _ = std::fs::create_dir_all(&data_dir);
    init_logging(&data_dir);
    i18n::init(None);

    let (audio_tx, audio_rx) = unbounded();
    let audio = audio::spawn(0.8, false, destination::Destination::default(), audio_tx, || {});
    let (resp_tx, resp_rx) = unbounded();
    let backend = match backend::Backend::new(data_dir, resp_tx, audio.clone(), Arc::new(|| {})) {
        Ok(b) => b,
        Err(e) => {
            eprintln!("ytm-tui: couldn't start: {e:#}");
            std::process::exit(1);
        }
    };
    if let Err(e) = tui::run(backend, audio, resp_rx, audio_rx) {
        eprintln!("ytm-tui: {e:#}");
        std::process::exit(1);
    }
}

fn init_logging(data_dir: &std::path::Path) {
    let mut builder = env_logger::Builder::from_env(
        env_logger::Env::default().default_filter_or(option_env!("YTM_DEFAULT_LOG").unwrap_or("warn,ytm_tui=info")),
    );
    if let Ok(file) = std::fs::File::create(data_dir.join("ytm-tui.log")) {
        builder.target(env_logger::Target::Pipe(Box::new(file)));
    } else {
        builder.filter_level(log::LevelFilter::Off);
    }
    builder.init();
}

/// Milliseconds since 1970, by the system clock (0 should it be set before then).
pub fn unix_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as u64)
}

/// Seconds since 1970, by the system clock.
pub fn unix_secs() -> u64 {
    unix_ms() / 1000
}

pub fn data_dir() -> std::path::PathBuf {
    if let Some(d) = std::env::var_os("YTM_DATA_DIR") {
        return d.into();
    }
    directories::ProjectDirs::from("", "", "ytm-rs").expect("no home directory").data_dir().to_path_buf()
}
