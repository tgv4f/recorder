use std::collections::{HashMap, VecDeque};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result};
use ntgcalls::{StreamDevice, StreamType};
use tgcalls::Calls;
use tokio::sync::Mutex;
use tracing::{debug, info, warn};

use crate::audio::{format_duration, progress_bar};
use crate::config::PlayerConfig;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RepeatMode {
    Off,
    One,
    All,
}

impl RepeatMode {
    pub fn label(self) -> &'static str {
        match self {
            Self::Off => "off",
            Self::One => "one (repeat track)",
            Self::All => "all (loop queue)",
        }
    }

    pub fn cycle(self) -> Self {
        match self {
            Self::Off => Self::One,
            Self::One => Self::All,
            Self::All => Self::Off,
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "off" | "none" | "0" | "false" => Some(Self::Off),
            "one" | "track" | "single" | "1" | "on" | "true" => Some(Self::One),
            "all" | "queue" | "loop" => Some(Self::All),
            _ => None,
        }
    }
}

#[derive(Debug, Clone)]
pub struct Track {
    pub title: String,
    pub source: String,
    pub added_by: Option<i64>,
    pub is_temp_download: bool,
}

impl Track {
    pub fn from_source(source: impl Into<String>, title: Option<String>, added_by: Option<i64>, is_temp: bool) -> Self {
        let source = source.into();
        let title = title.unwrap_or_else(|| {
            PathBuf::from(&source)
                .file_name()
                .map(|n| n.to_string_lossy().into_owned())
                .filter(|n| !n.is_empty())
                .unwrap_or_else(|| source.clone())
        });
        Self {
            title,
            source,
            added_by,
            is_temp_download: is_temp,
        }
    }
}

#[derive(Debug, Clone, Copy)]
pub enum SeekTarget {
    Absolute(Duration),
    Forward(Duration),
    Backward(Duration),
}

impl SeekTarget {
    /// Parses `90`, `1:30`, `1:02:03`, `+15`, `-10`, `+1:00`, `-0:30`.
    pub fn parse(raw: &str) -> Result<Self> {
        let s = raw.trim();
        anyhow::ensure!(!s.is_empty(), "empty seek offset");
        if let Some(rest) = s.strip_prefix('+') {
            Ok(Self::Forward(parse_hms(rest)?))
        } else if let Some(rest) = s.strip_prefix('-') {
            Ok(Self::Backward(parse_hms(rest)?))
        } else {
            Ok(Self::Absolute(parse_hms(s)?))
        }
    }
}

fn parse_hms(s: &str) -> Result<Duration> {
    let parts: Vec<&str> = s.trim().split(':').collect();
    let secs = match parts.as_slice() {
        [sec] => sec.parse::<u64>().context("invalid seconds")?,
        [min, sec] => {
            let m = min.parse::<u64>().context("invalid minutes")?;
            let sc = sec.parse::<u64>().context("invalid seconds")?;
            m * 60 + sc
        }
        [hr, min, sec] => {
            let h = hr.parse::<u64>().context("invalid hours")?;
            let m = min.parse::<u64>().context("invalid minutes")?;
            let sc = sec.parse::<u64>().context("invalid seconds")?;
            h * 3600 + m * 60 + sc
        }
        _ => anyhow::bail!("expected SS, MM:SS, or HH:MM:SS"),
    };
    Ok(Duration::from_secs(secs))
}

struct ChatPlayerState {
    current: Option<Track>,
    queue: VecDeque<Track>,
    repeat: RepeatMode,
    is_paused: bool,
    is_muted: bool,
    empty_since: Option<Instant>,
}

impl ChatPlayerState {
    fn new() -> Self {
        Self {
            current: None,
            queue: VecDeque::new(),
            repeat: RepeatMode::Off,
            is_paused: false,
            is_muted: false,
            empty_since: None,
        }
    }
}

#[derive(Clone)]
pub struct PlayerManager {
    calls: Calls,
    cfg: PlayerConfig,
    self_user_id: i64,
    chats: Arc<Mutex<HashMap<i64, ChatPlayerState>>>,
}

impl PlayerManager {
    pub fn new(calls: Calls, cfg: PlayerConfig, self_user_id: i64) -> Self {
        Self {
            calls,
            cfg,
            self_user_id,
            chats: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    pub fn downloads_dir(&self) -> &PathBuf {
        &self.cfg.downloads_dir
    }

    /// Plays `track` immediately if nothing is playing, otherwise appends it to the queue.
    /// Returns `(started_immediately, queue_position)`.
    pub async fn enqueue(&self, chat_id: i64, track: Track) -> Result<(bool, usize)> {
        let should_start_now = {
            let mut chats = self.chats.lock().await;
            let state = chats.entry(chat_id).or_insert_with(ChatPlayerState::new);
            if state.current.is_none() {
                state.current = Some(track.clone());
                state.is_paused = false;
                true
            } else {
                state.queue.push_back(track.clone());
                return Ok((false, state.queue.len()));
            }
        };

        if should_start_now {
            if let Err(e) = self.calls.play(chat_id, track.source.as_str()).await {
                let mut chats = self.chats.lock().await;
                if let Some(state) = chats.get_mut(&chat_id) {
                    state.current = None;
                }
                return Err(e.into());
            }
            info!("[{chat_id}] Playing: {}", track.title);
        }

        Ok((true, 0))
    }

    /// Interrupts current playback and plays `track` immediately (pushing old track back to front if requested).
    pub async fn play_now(&self, chat_id: i64, track: Track, requeue_current: bool) -> Result<()> {
        let prev = {
            let mut chats = self.chats.lock().await;
            let state = chats.entry(chat_id).or_insert_with(ChatPlayerState::new);
            let old = state.current.replace(track.clone());
            state.is_paused = false;
            if requeue_current && let Some(old_track) = old {
                state.queue.push_front(old_track);
                None
            } else {
                old
            }
        };

        if let Err(e) = self.calls.play(chat_id, track.source.as_str()).await {
            let mut chats = self.chats.lock().await;
            if let Some(state) = chats.get_mut(&chat_id) {
                state.current = None;
            }
            return Err(e.into());
        }

        if let Some(old) = prev {
            self.cleanup_track_if_temp(&old).await;
        }
        info!("[{chat_id}] Playing now: {}", track.title);
        Ok(())
    }

    pub async fn pause(&self, chat_id: i64) -> Result<()> {
        self.calls.pause(chat_id).await?;
        let mut chats = self.chats.lock().await;
        if let Some(state) = chats.get_mut(&chat_id) {
            state.is_paused = true;
        }
        Ok(())
    }

    pub async fn resume(&self, chat_id: i64) -> Result<()> {
        self.calls.resume(chat_id).await?;
        let mut chats = self.chats.lock().await;
        if let Some(state) = chats.get_mut(&chat_id) {
            state.is_paused = false;
        }
        Ok(())
    }

    pub async fn mute(&self, chat_id: i64) -> Result<()> {
        self.calls.mute(chat_id).await?;
        let mut chats = self.chats.lock().await;
        if let Some(state) = chats.get_mut(&chat_id) {
            state.is_muted = true;
        }
        Ok(())
    }

    pub async fn unmute(&self, chat_id: i64) -> Result<()> {
        self.calls.unmute(chat_id).await?;
        let mut chats = self.chats.lock().await;
        if let Some(state) = chats.get_mut(&chat_id) {
            state.is_muted = false;
        }
        Ok(())
    }

    pub async fn set_volume(&self, chat_id: i64, user_id: i64, volume: i32) -> Result<()> {
        let clamped = volume.clamp(1, 200);
        self.calls.set_volume(chat_id, user_id, clamped).await?;
        Ok(())
    }

    /// Seeks within the currently playing track using absolute or relative offsets.
    pub async fn seek(&self, chat_id: i64, target: SeekTarget) -> Result<Duration> {
        let source = {
            let chats = self.chats.lock().await;
            chats
                .get(&chat_id)
                .and_then(|s| s.current.as_ref())
                .map(|t| t.source.clone())
                .context("Nothing is currently playing")?
        };

        let current_elapsed = self
            .calls
            .progress(chat_id)
            .await
            .map(|p| p.elapsed)
            .unwrap_or(Duration::ZERO);

        let new_offset = match target {
            SeekTarget::Absolute(d) => d,
            SeekTarget::Forward(d) => current_elapsed.saturating_add(d),
            SeekTarget::Backward(d) => current_elapsed.saturating_sub(d),
        };

        self.calls.seek(chat_id, source.as_str(), new_offset).await?;
        let mut chats = self.chats.lock().await;
        if let Some(state) = chats.get_mut(&chat_id) {
            state.is_paused = false;
        }
        Ok(new_offset)
    }

    /// Skips `count` tracks (default 1) and returns the next track title if any.
    pub async fn skip(&self, chat_id: i64, count: usize) -> Result<Option<String>> {
        let count = count.max(1);
        let (dropped_tracks, next_track) = {
            let mut chats = self.chats.lock().await;
            let state = chats
                .get_mut(&chat_id)
                .context("Player is not active in this chat")?;

            let mut dropped = Vec::new();
            if let Some(cur) = state.current.take() {
                if state.repeat == RepeatMode::All {
                    state.queue.push_back(cur);
                } else {
                    dropped.push(cur);
                }
            }

            for _ in 1..count {
                if let Some(skipped) = state.queue.pop_front() {
                    if state.repeat == RepeatMode::All {
                        state.queue.push_back(skipped);
                    } else {
                        dropped.push(skipped);
                    }
                }
            }

            let next = state.queue.pop_front();
            state.current = next.clone();
            state.is_paused = false;
            (dropped, next)
        };

        for t in dropped_tracks {
            self.cleanup_track_if_temp(&t).await;
        }

        if let Some(next) = next_track {
            self.calls.play(chat_id, next.source.as_str()).await?;
            info!("[{chat_id}] Skipped -> now playing: {}", next.title);
            Ok(Some(next.title))
        } else {
            let _ = self.calls.set_audio(chat_id, None).await;
            info!("[{chat_id}] Skipped last track, queue is empty");
            Ok(None)
        }
    }

    pub async fn set_repeat(&self, chat_id: i64, mode: Option<RepeatMode>) -> RepeatMode {
        let mut chats = self.chats.lock().await;
        let state = chats.entry(chat_id).or_insert_with(ChatPlayerState::new);
        state.repeat = match mode {
            Some(m) => m,
            None => state.repeat.cycle(),
        };
        state.repeat
    }

    pub async fn shuffle(&self, chat_id: i64) -> usize {
        let mut chats = self.chats.lock().await;
        let Some(state) = chats.get_mut(&chat_id) else {
            return 0;
        };
        let len = state.queue.len();
        if len <= 1 {
            return len;
        }
        let mut vec: Vec<Track> = state.queue.drain(..).collect();
        let mut seed = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_nanos() as u64)
            .unwrap_or(0x9E37_79B9_7F4A_7C15);
        for i in (1..vec.len()).rev() {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            let j = (seed as usize) % (i + 1);
            vec.swap(i, j);
        }
        state.queue = vec.into();
        len
    }

    /// Removes a 1-based track index from the upcoming queue.
    pub async fn remove_at(&self, chat_id: i64, index_1based: usize) -> Result<Track> {
        anyhow::ensure!(index_1based >= 1, "index must be >= 1");
        let removed = {
            let mut chats = self.chats.lock().await;
            let state = chats
                .get_mut(&chat_id)
                .context("Player is not active in this chat")?;
            let idx = index_1based - 1;
            state
                .queue
                .remove(idx)
                .with_context(|| format!("No track at position {index_1based}"))?
        };
        self.cleanup_track_if_temp(&removed).await;
        Ok(removed)
    }

    /// Moves a 1-based queued track from `from` to `to`.
    pub async fn move_track(&self, chat_id: i64, from_1based: usize, to_1based: usize) -> Result<String> {
        anyhow::ensure!(from_1based >= 1 && to_1based >= 1, "indices must be >= 1");
        let mut chats = self.chats.lock().await;
        let state = chats
            .get_mut(&chat_id)
            .context("Player is not active in this chat")?;
        let len = state.queue.len();
        anyhow::ensure!(
            from_1based <= len && to_1based <= len,
            "indices must be between 1 and {len}"
        );
        let track = state.queue.remove(from_1based - 1).unwrap();
        let title = track.title.clone();
        state.queue.insert(to_1based - 1, track);
        Ok(title)
    }

    pub async fn clear_queue(&self, chat_id: i64) -> usize {
        let removed: Vec<Track> = {
            let mut chats = self.chats.lock().await;
            match chats.get_mut(&chat_id) {
                Some(state) => state.queue.drain(..).collect(),
                None => Vec::new(),
            }
        };
        let count = removed.len();
        for t in removed {
            self.cleanup_track_if_temp(&t).await;
        }
        count
    }

    /// Stops playback and clears queue. Leaves call if `leave_call` is true,
    /// otherwise clears only the outgoing audio source (preserving an active recorder).
    pub async fn stop(&self, chat_id: i64, leave_call: bool) -> Result<()> {
        let to_clean: Vec<Track> = {
            let mut chats = self.chats.lock().await;
            if let Some(mut state) = chats.remove(&chat_id) {
                let mut v = Vec::new();
                if let Some(cur) = state.current.take() {
                    v.push(cur);
                }
                v.extend(state.queue.drain(..));
                v
            } else {
                Vec::new()
            }
        };

        for t in to_clean {
            self.cleanup_track_if_temp(&t).await;
        }

        if leave_call {
            if let Err(e) = self.calls.leave(chat_id).await {
                debug!("Player leave({chat_id}) ignored error: {e}");
            }
        } else if let Err(e) = self.calls.set_audio(chat_id, None).await {
            debug!("Player clear audio({chat_id}) ignored error: {e}");
        }

        info!("[{chat_id}] Player stopped");
        Ok(())
    }

    pub async fn is_active(&self, chat_id: i64) -> bool {
        self.chats
            .lock()
            .await
            .get(&chat_id)
            .is_some_and(|s| s.current.is_some() || !s.queue.is_empty())
    }

    pub async fn active_chats(&self) -> Vec<i64> {
        self.chats.lock().await.keys().copied().collect()
    }

    /// Handles `GroupEvent::StreamEnded` for outgoing audio capture.
    pub async fn handle_stream_ended(
        &self,
        chat_id: i64,
        stream_type: StreamType,
        device: StreamDevice,
    ) {
        if stream_type != StreamType::Audio || device != StreamDevice::Microphone {
            return;
        }

        let (finished_to_delete, next_to_play) = {
            let mut chats = self.chats.lock().await;
            let Some(state) = chats.get_mut(&chat_id) else {
                return;
            };
            let Some(current) = state.current.clone() else {
                return;
            };

            match state.repeat {
                RepeatMode::One => (None, Some(current)),
                RepeatMode::All => {
                    state.queue.push_back(current);
                    let next = state.queue.pop_front();
                    state.current = next.clone();
                    state.is_paused = false;
                    (None, next)
                }
                RepeatMode::Off => {
                    let next = state.queue.pop_front();
                    state.current = next.clone();
                    state.is_paused = false;
                    (Some(current), next)
                }
            }
        };

        if let Some(finished) = finished_to_delete {
            self.cleanup_track_if_temp(&finished).await;
        }

        if let Some(next) = next_to_play {
            info!("[{chat_id}] Auto-advancing to: {}", next.title);
            if let Err(e) = self.calls.play(chat_id, next.source.as_str()).await {
                warn!("[{chat_id}] Failed to play next track '{}': {e}", next.title);
                let mut chats = self.chats.lock().await;
                if let Some(state) = chats.get_mut(&chat_id) {
                    state.current = None;
                }
            }
        } else {
            info!("[{chat_id}] Playback queue finished");
        }
    }

    /// Formats "Now Playing" status with live progress bar.
    pub async fn now_playing_html(&self, chat_id: i64) -> String {
        let snapshot = {
            let chats = self.chats.lock().await;
            chats.get(&chat_id).map(|s| {
                (
                    s.current.clone(),
                    s.queue.len(),
                    s.repeat,
                    s.is_paused,
                    s.is_muted,
                )
            })
        };

        let Some((Some(track), queued, repeat, is_paused, is_muted)) = snapshot else {
            return "⏹ <b>Nothing is playing right now.</b>".to_string();
        };

        let progress_line = match self.calls.progress(chat_id).await {
            Ok(p) => {
                let elapsed = p.elapsed.as_secs();
                let total = p.total.map(|d| d.as_secs());
                let bar = progress_bar(elapsed, total, 14);
                let time_str = match total {
                    Some(t) => format!("{} / {}", format_duration(elapsed), format_duration(t)),
                    None => format_duration(elapsed),
                };
                format!("<code>{bar}</code>  {time_str}")
            }
            Err(_) => "<code>[connecting...]</code>".to_string(),
        };

        let state_badge = if is_paused {
            "⏸ Paused"
        } else if is_muted {
            "🔇 Muted"
        } else {
            "▶️ Playing"
        };

        format!(
            "{state_badge}: <b>{}</b>\n{progress_line}\n🔁 Repeat: <code>{}</code> | 📜 Up next: <b>{queued}</b>",
            escape_html(&track.title),
            repeat.label()
        )
    }

    pub async fn queue_html(&self, chat_id: i64) -> String {
        let chats = self.chats.lock().await;
        let Some(state) = chats.get(&chat_id) else {
            return "📜 Queue is empty.".to_string();
        };

        let mut lines = Vec::new();
        if let Some(cur) = &state.current {
            let by = cur
                .added_by
                .map(|uid| format!(" <i>(by <code>{uid}</code>)</i>"))
                .unwrap_or_default();
            lines.push(format!("▶️ <b>Now:</b> {}{by}", escape_html(&cur.title)));
        }
        if state.queue.is_empty() {
            lines.push("📜 <i>No upcoming tracks in queue.</i>".to_string());
        } else {
            lines.push(format!("📜 <b>Queue ({} tracks):</b>", state.queue.len()));
            for (idx, t) in state.queue.iter().take(20).enumerate() {
                lines.push(format!("{}. {}", idx + 1, escape_html(&t.title)));
            }
            if state.queue.len() > 20 {
                lines.push(format!("... and {} more", state.queue.len() - 20));
            }
        }
        lines.push(format!("🔁 Repeat: <code>{}</code>", state.repeat.label()));
        lines.join("\n")
    }

    /// Background monitor that leaves empty voice chats after `empty_chat_timeout_secs`
    /// if no other participants are present and no recorder needs to stay.
    pub fn spawn_idle_monitor(
        &self,
        recorder: crate::recorder::RecorderManager,
    ) -> tokio::task::JoinHandle<()> {
        let player = self.clone();
        tokio::spawn(async move {
            if player.cfg.empty_chat_timeout_secs == 0 {
                return;
            }
            let timeout = Duration::from_secs(player.cfg.empty_chat_timeout_secs);
            let mut interval = tokio::time::interval(Duration::from_secs(5));

            loop {
                interval.tick().await;
                let active = player.active_chats().await;
                for chat_id in active {
                    if recorder.is_recording(chat_id).await {
                        continue;
                    }
                    let Ok(participants) = player.calls.get_participants(chat_id).await else {
                        continue;
                    };
                    let others = participants
                        .iter()
                        .filter(|p| !matches!(&p.peer, ferogram::tl::enums::Peer::User(u) if u.user_id == player.self_user_id))
                        .count();

                    let should_leave = {
                        let mut chats = player.chats.lock().await;
                        if let Some(state) = chats.get_mut(&chat_id) {
                            if others > 0 {
                                state.empty_since = None;
                                false
                            } else {
                                let since = *state.empty_since.get_or_insert_with(Instant::now);
                                since.elapsed() >= timeout
                            }
                        } else {
                            false
                        }
                    };

                    if should_leave {
                        info!(
                            "[{chat_id}] No other participants for {}s — stopping player and leaving",
                            timeout.as_secs()
                        );
                        let _ = player.stop(chat_id, true).await;
                    }
                }
            }
        })
    }

    async fn cleanup_track_if_temp(&self, track: &Track) {
        if self.cfg.cleanup_downloads && track.is_temp_download {
            let path = PathBuf::from(&track.source);
            if path.exists() {
                if let Err(e) = tokio::fs::remove_file(&path).await {
                    warn!("Failed to remove temp download '{}': {e}", path.display());
                } else {
                    debug!("Removed temp download '{}'", path.display());
                }
            }
        }
    }
}

pub fn escape_html(s: &str) -> String {
    s.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_seek_targets() {
        assert!(matches!(
            SeekTarget::parse("90").unwrap(),
            SeekTarget::Absolute(d) if d == Duration::from_secs(90)
        ));
        assert!(matches!(
            SeekTarget::parse("1:30").unwrap(),
            SeekTarget::Absolute(d) if d == Duration::from_secs(90)
        ));
        assert!(matches!(
            SeekTarget::parse("1:02:03").unwrap(),
            SeekTarget::Absolute(d) if d == Duration::from_secs(3723)
        ));
        assert!(matches!(
            SeekTarget::parse("+15").unwrap(),
            SeekTarget::Forward(d) if d == Duration::from_secs(15)
        ));
        assert!(matches!(
            SeekTarget::parse("-0:10").unwrap(),
            SeekTarget::Backward(d) if d == Duration::from_secs(10)
        ));
    }

    #[test]
    fn repeat_mode_cycles() {
        assert_eq!(RepeatMode::Off.cycle(), RepeatMode::One);
        assert_eq!(RepeatMode::One.cycle(), RepeatMode::All);
        assert_eq!(RepeatMode::All.cycle(), RepeatMode::Off);
    }
}
