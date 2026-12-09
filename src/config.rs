use anyhow::{Context, Result};
use serde::Deserialize;
use std::path::{Path, PathBuf};

#[derive(Debug, Clone, Deserialize)]
pub struct AppConfig {
    pub session: SessionConfig,
    #[serde(default)]
    pub control: ControlConfig,
    #[serde(default)]
    pub recorder: RecorderConfig,
    #[serde(default)]
    pub player: PlayerConfig,
}

#[derive(Debug, Clone, Deserialize)]
pub struct SessionConfig {
    #[serde(default = "default_session_path")]
    pub path: PathBuf,
    pub api_id: i32,
    pub api_hash: String,
}

#[derive(Debug, Clone, Deserialize)]
pub struct ControlConfig {
    #[serde(default = "default_prefix")]
    pub prefix: String,
    pub control_chat_id: Option<i64>,
    #[serde(default)]
    pub allowed_user_ids: Vec<i64>,
    pub default_chat_id: Option<i64>,
    pub send_to_chat_id: Option<i64>,
}

impl Default for ControlConfig {
    fn default() -> Self {
        Self {
            prefix: default_prefix(),
            control_chat_id: None,
            allowed_user_ids: Vec::new(),
            default_chat_id: None,
            send_to_chat_id: None,
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
pub struct RecorderConfig {
    #[serde(default = "default_recordings_dir")]
    pub output_dir: PathBuf,
    #[serde(default = "default_sample_rate")]
    pub sample_rate: u32,
    #[serde(default = "default_channels")]
    pub channels: u8,
    #[serde(default = "default_silence_threshold")]
    pub silence_threshold: f32,
    #[serde(default = "default_silence_duration_secs")]
    pub silence_duration_secs: f32,
    #[serde(default = "default_max_segment_secs")]
    pub max_segment_secs: f32,
    #[serde(default = "default_min_segment_secs")]
    pub min_segment_secs: f32,
    #[serde(default = "default_stale_timeout_secs")]
    pub stale_timeout_secs: f32,
    #[serde(default = "default_participants_poll_secs")]
    pub participants_poll_secs: f32,
    #[serde(default = "default_true")]
    pub save_local: bool,
    #[serde(default = "default_true")]
    pub upload_to_telegram: bool,
    #[serde(default = "default_true")]
    pub prefer_opus: bool,
}

impl Default for RecorderConfig {
    fn default() -> Self {
        Self {
            output_dir: default_recordings_dir(),
            sample_rate: default_sample_rate(),
            channels: default_channels(),
            silence_threshold: default_silence_threshold(),
            silence_duration_secs: default_silence_duration_secs(),
            max_segment_secs: default_max_segment_secs(),
            min_segment_secs: default_min_segment_secs(),
            stale_timeout_secs: default_stale_timeout_secs(),
            participants_poll_secs: default_participants_poll_secs(),
            save_local: true,
            upload_to_telegram: true,
            prefer_opus: true,
        }
    }
}

impl RecorderConfig {
    /// Bytes per second of signed 16-bit little-endian PCM.
    pub fn bytes_per_second(&self) -> usize {
        self.sample_rate as usize * self.channels as usize * 2
    }
}

#[derive(Debug, Clone, Deserialize)]
pub struct PlayerConfig {
    #[serde(default = "default_downloads_dir")]
    pub downloads_dir: PathBuf,
    #[serde(default = "default_empty_chat_timeout_secs")]
    pub empty_chat_timeout_secs: u64,
    #[serde(default = "default_true")]
    pub cleanup_downloads: bool,
}

impl Default for PlayerConfig {
    fn default() -> Self {
        Self {
            downloads_dir: default_downloads_dir(),
            empty_chat_timeout_secs: default_empty_chat_timeout_secs(),
            cleanup_downloads: true,
        }
    }
}

impl AppConfig {
    pub fn load(path: &Path) -> Result<Self> {
        let raw = std::fs::read_to_string(path).with_context(|| {
            format!(
                "Failed to read config file '{}'. Copy config.sample.toml to config.toml and fill in api_id / api_hash.",
                path.display()
            )
        })?;
        let mut cfg: AppConfig =
            toml::from_str(&raw).with_context(|| format!("Invalid TOML in '{}'", path.display()))?;

        // Allow environment overrides for quick testing.
        if let Ok(api_id) = std::env::var("API_ID")
            && let Ok(parsed) = api_id.parse::<i32>()
        {
            cfg.session.api_id = parsed;
        }
        if let Ok(api_hash) = std::env::var("API_HASH")
            && !api_hash.is_empty()
        {
            cfg.session.api_hash = api_hash;
        }

        anyhow::ensure!(
            cfg.session.api_id > 0 && !cfg.session.api_hash.is_empty(),
            "session.api_id and session.api_hash must be configured"
        );
        anyhow::ensure!(
            cfg.recorder.channels == 1 || cfg.recorder.channels == 2,
            "recorder.channels must be 1 or 2"
        );

        Ok(cfg)
    }
}

fn default_session_path() -> PathBuf {
    PathBuf::from("tgv4f.session")
}
fn default_prefix() -> String {
    "!".to_string()
}
fn default_recordings_dir() -> PathBuf {
    PathBuf::from("recordings")
}
fn default_downloads_dir() -> PathBuf {
    PathBuf::from("downloads")
}
fn default_sample_rate() -> u32 {
    48_000
}
fn default_channels() -> u8 {
    2
}
fn default_silence_threshold() -> f32 {
    0.01
}
fn default_silence_duration_secs() -> f32 {
    2.5
}
fn default_max_segment_secs() -> f32 {
    30.0
}
fn default_min_segment_secs() -> f32 {
    0.5
}
fn default_stale_timeout_secs() -> f32 {
    4.0
}
fn default_participants_poll_secs() -> f32 {
    3.0
}
fn default_empty_chat_timeout_secs() -> u64 {
    60
}
fn default_true() -> bool {
    true
}
