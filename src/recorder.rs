use std::collections::{HashMap, HashSet};
use std::io::Cursor;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use chrono::Utc;
use ferogram::{Client, InputMessage, tl};
use ntgcalls::{AudioDescription, Format, Frame, MediaDescription, MediaSource, StreamDevice, StreamMode};
use tgcalls::{Calls, Media};
use tokio::sync::{Mutex, mpsc};
use tracing::{debug, info, warn};

use crate::audio::{encode_segment, pcm_s16le_rms};
use crate::config::RecorderConfig;

#[derive(Debug, Clone)]
pub struct RecorderStatus {
    pub chat_id: i64,
    pub mode: RecordingMode,
    pub send_to_chat_id: Option<i64>,
    pub listen_user_ids: Vec<i64>,
    pub known_speakers: usize,
    pub segments_flushed: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RecordingMode {
    PerSpeakerSsrc,
    MixedFile(PathBuf),
}

enum WorkerMsg {
    Frames(Vec<Frame>),
    RefreshParticipants,
    FlushStale,
    Stop,
}

struct SpeakerBuffer {
    pcm: Vec<u8>,
    has_speech: bool,
    trailing_silence_bytes: usize,
    last_frame_at: Instant,
}

impl SpeakerBuffer {
    fn new() -> Self {
        Self {
            pcm: Vec::new(),
            has_speech: false,
            trailing_silence_bytes: 0,
            last_frame_at: Instant::now(),
        }
    }
}

struct ActiveSession {
    chat_id: i64,
    mode: RecordingMode,
    send_to_chat_id: Option<i64>,
    listen_user_ids: HashSet<i64>,
    tx: mpsc::UnboundedSender<WorkerMsg>,
    worker_handle: tokio::task::JoinHandle<()>,
    poll_handle: tokio::task::JoinHandle<()>,
    known_speakers: Arc<Mutex<usize>>,
    segments_flushed: Arc<Mutex<u64>>,
}

#[derive(Clone)]
pub struct RecorderManager {
    client: Client,
    calls: Calls,
    cfg: RecorderConfig,
    self_user_id: i64,
    sessions: Arc<Mutex<HashMap<i64, ActiveSession>>>,
}

impl RecorderManager {
    pub fn new(client: Client, calls: Calls, cfg: RecorderConfig, self_user_id: i64) -> Self {
        Self {
            client,
            calls,
            cfg,
            self_user_id,
            sessions: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    /// Starts per-speaker SSRC segmented recording in `chat_id`.
    /// Can run concurrently with the Player in the same voice chat.
    pub async fn start_per_speaker(
        &self,
        chat_id: i64,
        send_to_chat_id: Option<i64>,
        listen_user_ids: Vec<i64>,
    ) -> Result<()> {
        if self.is_recording(chat_id).await {
            anyhow::bail!("Recorder is already running in chat {chat_id}");
        }

        if self.cfg.save_local {
            tokio::fs::create_dir_all(&self.cfg.output_dir)
                .await
                .with_context(|| {
                    format!(
                        "failed to create recordings directory '{}'",
                        self.cfg.output_dir.display()
                    )
                })?;
        }

        // Attach external PCM playback sink so ntgcalls emits decoded frames per SSRC.
        let playback_media = MediaDescription {
            microphone: Some(AudioDescription {
                media_source: MediaSource::External,
                sample_rate: self.cfg.sample_rate,
                channel_count: self.cfg.channels,
                input: String::new(),
                keep_open: true,
                bitrate: None,
                format: Some(Format::Pcm),
                max_delay_ms: None,
            }),
            speaker: None,
            camera: None,
            screen: None,
        };

        self.calls
            .record(chat_id, playback_media)
            .await
            .with_context(|| format!("failed to start voice chat recording in {chat_id}"))?;

        let (tx, rx) = mpsc::unbounded_channel::<WorkerMsg>();
        let listen_set: HashSet<i64> = listen_user_ids.iter().copied().collect();
        let known_speakers = Arc::new(Mutex::new(0usize));
        let segments_flushed = Arc::new(Mutex::new(0u64));

        let worker_handle = tokio::spawn(run_recorder_worker(
            chat_id,
            self.client.clone(),
            self.calls.clone(),
            self.cfg.clone(),
            self.self_user_id,
            send_to_chat_id,
            listen_set.clone(),
            known_speakers.clone(),
            segments_flushed.clone(),
            rx,
        ));

        // Trigger an immediate participant lookup so initial speakers are mapped right away.
        let _ = tx.send(WorkerMsg::RefreshParticipants);

        let poll_tx = tx.clone();
        let poll_interval = Duration::from_secs_f32(self.cfg.participants_poll_secs.max(1.0));
        let poll_handle = tokio::spawn(async move {
            let mut participants_tick = tokio::time::interval(poll_interval);
            let mut stale_tick = tokio::time::interval(Duration::from_secs(1));
            loop {
                tokio::select! {
                    _ = participants_tick.tick() => {
                        if poll_tx.send(WorkerMsg::RefreshParticipants).is_err() {
                            break;
                        }
                    }
                    _ = stale_tick.tick() => {
                        if poll_tx.send(WorkerMsg::FlushStale).is_err() {
                            break;
                        }
                    }
                }
            }
        });

        self.sessions.lock().await.insert(
            chat_id,
            ActiveSession {
                chat_id,
                mode: RecordingMode::PerSpeakerSsrc,
                send_to_chat_id,
                listen_user_ids: listen_set,
                tx,
                worker_handle,
                poll_handle,
                known_speakers,
                segments_flushed,
            },
        );

        info!("Recorder (per-SSRC) started in chat {chat_id}");
        Ok(())
    }

    /// Starts direct mixed-room recording to a single audio file (`.ogg`, `.wav`, `.mp3`, `.flac`, etc.).
    pub async fn start_mixed_file(&self, chat_id: i64, output_path: PathBuf) -> Result<()> {
        if self.is_recording(chat_id).await {
            anyhow::bail!("Recorder is already running in chat {chat_id}");
        }

        if let Some(parent) = output_path.parent()
            && !parent.as_os_str().is_empty()
        {
            tokio::fs::create_dir_all(parent).await?;
        }

        let path_str = output_path.to_string_lossy().into_owned();
        let media = Media::record_audio(&path_str).await;
        self.calls
            .record(chat_id, media)
            .await
            .with_context(|| format!("failed to start mixed recording to '{path_str}'"))?;

        let (tx, mut rx) = mpsc::unbounded_channel::<WorkerMsg>();
        let worker_handle = tokio::spawn(async move {
            while let Some(msg) = rx.recv().await {
                if matches!(msg, WorkerMsg::Stop) {
                    break;
                }
            }
        });
        let poll_handle = tokio::spawn(async {});

        self.sessions.lock().await.insert(
            chat_id,
            ActiveSession {
                chat_id,
                mode: RecordingMode::MixedFile(output_path.clone()),
                send_to_chat_id: None,
                listen_user_ids: HashSet::new(),
                tx,
                worker_handle,
                poll_handle,
                known_speakers: Arc::new(Mutex::new(0)),
                segments_flushed: Arc::new(Mutex::new(0)),
            },
        );

        info!(
            "Recorder (mixed file) started in chat {chat_id} -> {}",
            output_path.display()
        );
        Ok(())
    }

    /// Routes decoded audio frames from `Calls::on_frames` without blocking the WebRTC thread.
    pub fn handle_frames(
        &self,
        chat_id: i64,
        mode: StreamMode,
        device: StreamDevice,
        frames: Vec<Frame>,
    ) {
        if mode != StreamMode::Playback || device != StreamDevice::Microphone || frames.is_empty() {
            return;
        }
        let sessions = self.sessions.clone();
        tokio::spawn(async move {
            let guard = sessions.lock().await;
            if let Some(session) = guard.get(&chat_id)
                && matches!(session.mode, RecordingMode::PerSpeakerSsrc)
            {
                let _ = session.tx.send(WorkerMsg::Frames(frames));
            }
        });
    }

    /// Notifies the recorder that participants changed so SSRC mapping updates immediately.
    pub fn notify_participant_update(&self, chat_id: i64) {
        let sessions = self.sessions.clone();
        tokio::spawn(async move {
            let guard = sessions.lock().await;
            if let Some(session) = guard.get(&chat_id) {
                let _ = session.tx.send(WorkerMsg::RefreshParticipants);
            }
        });
    }

    pub async fn is_recording(&self, chat_id: i64) -> bool {
        self.sessions.lock().await.contains_key(&chat_id)
    }

    pub async fn active_chats(&self) -> Vec<i64> {
        self.sessions.lock().await.keys().copied().collect()
    }

    pub async fn status(&self, chat_id: i64) -> Option<RecorderStatus> {
        let guard = self.sessions.lock().await;
        let session = guard.get(&chat_id)?;
        let known_speakers = *session.known_speakers.lock().await;
        let segments_flushed = *session.segments_flushed.lock().await;
        Some(RecorderStatus {
            chat_id: session.chat_id,
            mode: session.mode.clone(),
            send_to_chat_id: session.send_to_chat_id,
            listen_user_ids: session.listen_user_ids.iter().copied().collect(),
            known_speakers,
            segments_flushed,
        })
    }

    /// Stops recording in `chat_id`, flushing all pending speaker buffers.
    /// If `leave_call` is true, also leaves the voice chat; otherwise clears only the Playback sink
    /// so an active Player in the same call keeps playing uninterrupted.
    pub async fn stop(&self, chat_id: i64, leave_call: bool) -> Result<bool> {
        let Some(session) = self.sessions.lock().await.remove(&chat_id) else {
            return Ok(false);
        };

        session.poll_handle.abort();
        let _ = session.tx.send(WorkerMsg::Stop);
        let _ = session.worker_handle.await;

        let empty_playback = MediaDescription {
            microphone: None,
            speaker: None,
            camera: None,
            screen: None,
        };

        if leave_call {
            if let Err(e) = self.calls.leave(chat_id).await {
                warn!("Recorder leave({chat_id}) warning: {e}");
            }
        } else if let Err(e) = self
            .calls
            .set_sources(chat_id, StreamMode::Playback, &empty_playback)
            .await
        {
            warn!("Recorder clear playback sources ({chat_id}) warning: {e}");
        }

        info!("Recorder stopped in chat {chat_id}");
        Ok(true)
    }

    pub async fn stop_all(&self, leave_calls: bool) {
        let chats = self.active_chats().await;
        for chat_id in chats {
            let _ = self.stop(chat_id, leave_calls).await;
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn run_recorder_worker(
    chat_id: i64,
    client: Client,
    calls: Calls,
    cfg: RecorderConfig,
    self_user_id: i64,
    send_to_chat_id: Option<i64>,
    listen_user_ids: HashSet<i64>,
    known_speakers: Arc<Mutex<usize>>,
    segments_flushed: Arc<Mutex<u64>>,
    mut rx: mpsc::UnboundedReceiver<WorkerMsg>,
) {
    let bytes_per_sec = cfg.bytes_per_second();
    let silence_flush_bytes = (bytes_per_sec as f32 * cfg.silence_duration_secs) as usize;
    let max_segment_bytes = (bytes_per_sec as f32 * cfg.max_segment_secs) as usize;
    let min_segment_bytes = (bytes_per_sec as f32 * cfg.min_segment_secs) as usize;
    let tail_keep_bytes = (bytes_per_sec as f32 * 0.2) as usize;
    let stale_timeout = Duration::from_secs_f32(cfg.stale_timeout_secs.max(1.0));

    // Maps SSRC -> Telegram peer ID (both signed and unsigned 32-bit representations).
    let mut ssrc_to_user: HashMap<i64, i64> = HashMap::new();
    // Active audio buffers keyed by speaker ID (resolved user_id, or negative SSRC fallback if unknown).
    let mut buffers: HashMap<i64, SpeakerBuffer> = HashMap::new();

    while let Some(msg) = rx.recv().await {
        match msg {
            WorkerMsg::RefreshParticipants => {
                match calls.get_participants(chat_id).await {
                    Ok(participants) => {
                        let mut mapped_users = HashSet::new();
                        for p in participants {
                            let Some(uid) = extract_participant_id(&p.peer) else {
                                continue;
                            };
                            if uid == self_user_id {
                                continue;
                            }
                            let ssrc_signed = p.source as i64;
                            let ssrc_unsigned = (p.source as u32) as i64;
                            ssrc_to_user.insert(ssrc_signed, uid);
                            ssrc_to_user.insert(ssrc_unsigned, uid);
                            mapped_users.insert(uid);
                        }
                        *known_speakers.lock().await = mapped_users.len();
                        debug!(
                            "[{chat_id}] Refreshed SSRC map: {} active remote speakers",
                            mapped_users.len()
                        );
                    }
                    Err(e) => {
                        debug!("[{chat_id}] get_participants error: {e}");
                    }
                }
            }

            WorkerMsg::Frames(frames) => {
                let now = Instant::now();
                for frame in frames {
                    if frame.data.is_empty() {
                        continue;
                    }

                    let resolved_uid = ssrc_to_user.get(&frame.ssrc).copied();
                    if !listen_user_ids.is_empty() {
                        match resolved_uid {
                            Some(uid) if listen_user_ids.contains(&uid) => {}
                            _ => continue,
                        }
                    }

                    // Positive ID = resolved Telegram user/channel ID; negative = unresolved SSRC fallback.
                    let speaker_key = resolved_uid.unwrap_or_else(|| -frame.ssrc.abs().max(1));

                    let rms = pcm_s16le_rms(&frame.data);
                    let is_silent = rms < cfg.silence_threshold;

                    let buf = buffers
                        .entry(speaker_key)
                        .or_insert_with(SpeakerBuffer::new);
                    buf.last_frame_at = now;

                    // Drop leading silence before the speaker actually starts talking.
                    if !buf.has_speech && is_silent {
                        continue;
                    }

                    buf.pcm.extend_from_slice(&frame.data);
                    if is_silent {
                        buf.trailing_silence_bytes += frame.data.len();
                    } else {
                        buf.has_speech = true;
                        buf.trailing_silence_bytes = 0;
                    }

                    let reached_silence =
                        buf.has_speech && buf.trailing_silence_bytes >= silence_flush_bytes;
                    let reached_max = buf.pcm.len() >= max_segment_bytes;

                    if reached_silence || reached_max {
                        let trim_bytes = if reached_silence {
                            buf.trailing_silence_bytes.saturating_sub(tail_keep_bytes)
                        } else {
                            0
                        };
                        let pcm = take_trimmed_buffer(buf, trim_bytes);
                        if pcm.len() >= min_segment_bytes {
                            spawn_flush_segment(
                                chat_id,
                                speaker_key,
                                pcm,
                                client.clone(),
                                cfg.clone(),
                                send_to_chat_id,
                                segments_flushed.clone(),
                            );
                        }
                    }
                }
            }

            WorkerMsg::FlushStale => {
                let now = Instant::now();
                let stale_keys: Vec<i64> = buffers
                    .iter()
                    .filter(|(_, b)| {
                        b.has_speech && now.duration_since(b.last_frame_at) >= stale_timeout
                    })
                    .map(|(&k, _)| k)
                    .collect();

                for speaker_key in stale_keys {
                    if let Some(buf) = buffers.get_mut(&speaker_key) {
                        let trim_bytes = buf.trailing_silence_bytes.saturating_sub(tail_keep_bytes);
                        let pcm = take_trimmed_buffer(buf, trim_bytes);
                        if pcm.len() >= min_segment_bytes {
                            spawn_flush_segment(
                                chat_id,
                                speaker_key,
                                pcm,
                                client.clone(),
                                cfg.clone(),
                                send_to_chat_id,
                                segments_flushed.clone(),
                            );
                        }
                    }
                }
            }

            WorkerMsg::Stop => {
                for (speaker_key, mut buf) in buffers.drain() {
                    if !buf.has_speech {
                        continue;
                    }
                    let trim_bytes = buf.trailing_silence_bytes.saturating_sub(tail_keep_bytes);
                    let pcm = take_trimmed_buffer(&mut buf, trim_bytes);
                    if pcm.len() >= min_segment_bytes {
                        flush_segment_now(
                            chat_id,
                            speaker_key,
                            pcm,
                            &client,
                            &cfg,
                            send_to_chat_id,
                            &segments_flushed,
                        )
                        .await;
                    }
                }
                break;
            }
        }
    }
}

fn take_trimmed_buffer(buf: &mut SpeakerBuffer, trim_bytes: usize) -> Vec<u8> {
    let mut pcm = std::mem::take(&mut buf.pcm);
    buf.has_speech = false;
    buf.trailing_silence_bytes = 0;

    if trim_bytes > 0 && trim_bytes < pcm.len() {
        // Keep alignment on 4-byte boundary (stereo s16le frame).
        let new_len = (pcm.len() - trim_bytes) & !3;
        pcm.truncate(new_len);
    }
    pcm
}

fn spawn_flush_segment(
    chat_id: i64,
    speaker_key: i64,
    pcm: Vec<u8>,
    client: Client,
    cfg: RecorderConfig,
    send_to_chat_id: Option<i64>,
    segments_flushed: Arc<Mutex<u64>>,
) {
    tokio::spawn(async move {
        flush_segment_now(
            chat_id,
            speaker_key,
            pcm,
            &client,
            &cfg,
            send_to_chat_id,
            &segments_flushed,
        )
        .await;
    });
}

async fn flush_segment_now(
    chat_id: i64,
    speaker_key: i64,
    pcm: Vec<u8>,
    client: &Client,
    cfg: &RecorderConfig,
    send_to_chat_id: Option<i64>,
    segments_flushed: &Arc<Mutex<u64>>,
) {
    let encoded = encode_segment(&pcm, cfg.sample_rate, cfg.channels, cfg.prefer_opus).await;
    let duration_secs = encoded.duration_secs;
    let ts = Utc::now().format("%Y%m%d_%H%M%S_%3f");

    let speaker_folder = if speaker_key > 0 {
        format!("user_{speaker_key}")
    } else {
        format!("ssrc_{}", -speaker_key)
    };
    let filename = format!("{speaker_folder}_{ts}.{}", encoded.extension);

    if cfg.save_local {
        let dir = cfg
            .output_dir
            .join(chat_id.to_string())
            .join(&speaker_folder);
        if let Err(e) = tokio::fs::create_dir_all(&dir).await {
            warn!("Failed to create '{}': {e}", dir.display());
        } else {
            let filepath = dir.join(&filename);
            if let Err(e) = tokio::fs::write(&filepath, &encoded.bytes).await {
                warn!("Failed to write '{}': {e}", filepath.display());
            } else {
                info!(
                    "[{chat_id}] Saved segment {} ({:.1}s, {} KB)",
                    filepath.display(),
                    duration_secs,
                    encoded.bytes.len() / 1024
                );
            }
        }
    }

    if cfg.upload_to_telegram
        && let Some(target_chat) = send_to_chat_id
    {
        match client
            .upload(Cursor::new(encoded.bytes.clone()), &filename)
            .await
        {
            Ok(uploaded) => {
                let uploaded = uploaded.duration(duration_secs);
                let media = uploaded.as_auto_media();
                let speaker_display = if speaker_key > 0 {
                    format!("<code>{speaker_key}</code>")
                } else {
                    format!("SSRC <code>{}</code>", -speaker_key)
                };
                let caption = format!(
                    "🎙 Chat <code>{chat_id}</code> | Speaker {speaker_display} | <b>{duration_secs:.1}s</b>"
                );
                if let Err(e) = client
                    .send_file(target_chat, media, &InputMessage::html(caption))
                    .await
                {
                    warn!("[{chat_id}] Failed to send recorded segment to {target_chat}: {e}");
                } else {
                    info!(
                        "[{chat_id}] Uploaded segment {filename} ({duration_secs:.1}s) to {target_chat}"
                    );
                }
            }
            Err(e) => {
                warn!("[{chat_id}] Failed to upload segment {filename}: {e}");
            }
        }
    }

    *segments_flushed.lock().await += 1;
}

fn extract_participant_id(peer: &tl::enums::Peer) -> Option<i64> {
    match peer {
        tl::enums::Peer::User(u) => Some(u.user_id),
        tl::enums::Peer::Chat(c) => Some(-c.chat_id),
        tl::enums::Peer::Channel(c) => Some(-(1_000_000_000_000 + c.channel_id)),
    }
}
