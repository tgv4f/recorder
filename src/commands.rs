use std::path::PathBuf;
use std::sync::Arc;

use anyhow::{Context, Result};
use ferogram::update::IncomingMessage;
use ferogram::{Client, InputMessage, tl};
use ntgcalls::MediaDescription;
use tgcalls::Calls;
use tokio::sync::Mutex;
use tracing::{info, warn};

use crate::audio::format_duration;
use crate::config::ControlConfig;
use crate::player::{PlayerManager, RepeatMode, SeekTarget, Track, escape_html};
use crate::recorder::{RecorderManager, RecordingMode};

#[derive(Clone)]
pub struct AppContext {
    pub client: Client,
    pub calls: Calls,
    pub recorder: RecorderManager,
    pub player: PlayerManager,
    pub control: ControlConfig,
    pub self_user_id: i64,
    /// Active target voice chat (used when a command does not explicitly pass a chat ID).
    pub active_chat_id: Arc<Mutex<Option<i64>>>,
}

impl AppContext {
    pub fn new(
        client: Client,
        calls: Calls,
        recorder: RecorderManager,
        player: PlayerManager,
        control: ControlConfig,
        self_user_id: i64,
    ) -> Self {
        let initial = control.default_chat_id;
        Self {
            client,
            calls,
            recorder,
            player,
            control,
            self_user_id,
            active_chat_id: Arc::new(Mutex::new(initial)),
        }
    }

    pub fn is_authorized_message(&self, msg: &IncomingMessage) -> bool {
        let chat_id = msg.peer_id().map(peer_to_bot_api_id).unwrap_or(0);

        if let Some(ctrl_chat) = self.control.control_chat_id
            && chat_id != ctrl_chat
        {
            return false;
        }

        if self.control.allowed_user_ids.is_empty() {
            return msg.outgoing();
        }

        if msg.outgoing() {
            return true;
        }

        msg.sender_id()
            .and_then(|p| match p {
                tl::enums::Peer::User(u) => Some(u.user_id),
                _ => None,
            })
            .is_some_and(|uid| self.control.allowed_user_ids.contains(&uid))
    }

    pub async fn handle_telegram_message(&self, msg: IncomingMessage) {
        if !self.is_authorized_message(&msg) {
            return;
        }

        let text = msg.text().unwrap_or("").trim();
        let Some(without_prefix) = text.strip_prefix(&self.control.prefix) else {
            return;
        };

        let Some(reply_peer) = msg.peer_id().cloned() else {
            return;
        };
        let msg_chat_id = peer_to_bot_api_id(&reply_peer);
        let sender_id = msg.sender_id().and_then(|p| match p {
            tl::enums::Peer::User(u) => Some(u.user_id),
            _ => None,
        });

        let response = self
            .execute_command(without_prefix, Some(&msg), Some(msg_chat_id), sender_id)
            .await;

        let html = match response {
            Ok(Some(text)) => text,
            Ok(None) => return,
            Err(e) => format!("❌ <b>Error:</b> <code>{}</code>", escape_html(&e.to_string())),
        };

        if let Err(e) = self
            .client
            .send_message(
                reply_peer,
                InputMessage::html(html).reply_to(Some(msg.id())),
            )
            .await
        {
            warn!("Failed to reply to command: {e}");
        }
    }

    pub async fn handle_cli_line(&self, line: &str) -> Option<String> {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            return None;
        }
        let cleaned = trimmed
            .strip_prefix(&self.control.prefix)
            .unwrap_or(trimmed);

        match self
            .execute_command(cleaned, None, None, Some(self.self_user_id))
            .await
        {
            Ok(Some(html)) => Some(strip_basic_html(&html)),
            Ok(None) => None,
            Err(e) => Some(format!("Error: {e}")),
        }
    }

    async fn resolve_target_chat(&self, explicit: Option<&str>, fallback_chat: Option<i64>) -> Result<i64> {
        if let Some(raw) = explicit
            && raw != "-"
        {
            return self.resolve_chat_arg(raw).await;
        }
        if let Some(active) = *self.active_chat_id.lock().await {
            return Ok(active);
        }
        if let Some(default) = self.control.default_chat_id {
            return Ok(default);
        }
        if let Some(fb) = fallback_chat
            && fb < 0
        {
            return Ok(fb);
        }
        anyhow::bail!(
            "No target voice chat set. Pass a chat ID/@username or run `use <chat_id>` first."
        )
    }

    async fn resolve_chat_arg(&self, raw: &str) -> Result<i64> {
        let trimmed = raw.trim();
        if let Ok(id) = trimmed.parse::<i64>() {
            return Ok(id);
        }
        let peer = self
            .client
            .resolve(trimmed)
            .await
            .with_context(|| format!("failed to resolve '{trimmed}'"))?;
        Ok(peer_to_bot_api_id(&peer))
    }

    async fn execute_command(
        &self,
        raw_cmd: &str,
        tg_msg: Option<&IncomingMessage>,
        msg_chat_id: Option<i64>,
        sender_id: Option<i64>,
    ) -> Result<Option<String>> {
        let mut parts = raw_cmd.split_whitespace();
        let Some(cmd) = parts.next() else {
            return Ok(None);
        };
        let cmd = cmd.to_ascii_lowercase();
        let rest = raw_cmd[cmd.len()..].trim();
        let args: Vec<&str> = parts.collect();

        match cmd.as_str() {
            "help" | "h" => Ok(Some(help_html(&self.control.prefix))),

            "use" | "chat" => {
                let target = args
                    .first()
                    .copied()
                    .context("Usage: use <chat_id | @username>")?;
                let chat_id = self.resolve_chat_arg(target).await?;
                *self.active_chat_id.lock().await = Some(chat_id);
                Ok(Some(format!(
                    "🎯 Active voice chat set to <code>{chat_id}</code> (use <code>{}join</code>, <code>{}play</code>, or <code>{}rec</code> to join)",
                    self.control.prefix, self.control.prefix, self.control.prefix
                )))
            }

            "join" => {
                let chat_id = self
                    .resolve_target_chat(args.first().copied(), msg_chat_id)
                    .await?;
                *self.active_chat_id.lock().await = Some(chat_id);
                if self.calls.is_joined(chat_id).await {
                    return Ok(Some(format!(
                        "ℹ️ Already joined voice chat <code>{chat_id}</code>"
                    )));
                }
                let silent = MediaDescription {
                    microphone: None,
                    speaker: None,
                    camera: None,
                    screen: None,
                };
                self.calls
                    .play_media(chat_id, silent)
                    .await
                    .with_context(|| format!("failed to join voice chat {chat_id}"))?;
                Ok(Some(format!("✅ Joined voice chat <code>{chat_id}</code>")))
            }

            // ================= PLAYER COMMANDS =================
            "play" | "add" | "p" => {
                let chat_id = self.resolve_target_chat(None, msg_chat_id).await?;
                let track = self
                    .resolve_track_from_command(rest, tg_msg, sender_id)
                    .await?;
                let title = track.title.clone();
                let (started_now, pos) = self.player.enqueue(chat_id, track).await?;
                *self.active_chat_id.lock().await = Some(chat_id);
                if started_now {
                    Ok(Some(format!(
                        "▶️ Playing in <code>{chat_id}</code>: <b>{}</b>",
                        escape_html(&title)
                    )))
                } else {
                    Ok(Some(format!(
                        "➕ Queued at <b>#{pos}</b>: <b>{}</b>",
                        escape_html(&title)
                    )))
                }
            }

            "playnow" | "pn" => {
                let chat_id = self.resolve_target_chat(None, msg_chat_id).await?;
                let track = self
                    .resolve_track_from_command(rest, tg_msg, sender_id)
                    .await?;
                let title = track.title.clone();
                self.player.play_now(chat_id, track, true).await?;
                *self.active_chat_id.lock().await = Some(chat_id);
                Ok(Some(format!(
                    "⚡ Playing now in <code>{chat_id}</code>: <b>{}</b>",
                    escape_html(&title)
                )))
            }

            "pause" => {
                let chat_id = self.resolve_target_chat(args.first().copied(), msg_chat_id).await?;
                self.player.pause(chat_id).await?;
                Ok(Some(format!("⏸ Paused playback in <code>{chat_id}</code>")))
            }

            "resume" | "unpause" => {
                let chat_id = self.resolve_target_chat(args.first().copied(), msg_chat_id).await?;
                self.player.resume(chat_id).await?;
                Ok(Some(format!("▶️ Resumed playback in <code>{chat_id}</code>")))
            }

            "skip" | "next" => {
                let count = args.first().and_then(|s| s.parse::<usize>().ok()).unwrap_or(1);
                let chat_id = self.resolve_target_chat(None, msg_chat_id).await?;
                match self.player.skip(chat_id, count).await? {
                    Some(next) => Ok(Some(format!(
                        "⏭ Skipped. Now playing: <b>{}</b>",
                        escape_html(&next)
                    ))),
                    None => Ok(Some("⏭ Skipped. Queue is now empty.".to_string())),
                }
            }

            "seek" => {
                let raw_offset = args
                    .first()
                    .copied()
                    .context("Usage: seek <SS | MM:SS | +15 | -10>")?;
                let target = SeekTarget::parse(raw_offset)?;
                let chat_id = self.resolve_target_chat(None, msg_chat_id).await?;
                let new_pos = self.player.seek(chat_id, target).await?;
                Ok(Some(format!(
                    "⏩ Seeked to <code>{}</code>",
                    format_duration(new_pos.as_secs())
                )))
            }

            "repeat" | "loop" => {
                let chat_id = self.resolve_target_chat(None, msg_chat_id).await?;
                let parsed = match args.first() {
                    Some(raw) => Some(
                        RepeatMode::parse(raw)
                            .context("Usage: repeat [off | one | all]")?,
                    ),
                    None => None,
                };
                let mode = self.player.set_repeat(chat_id, parsed).await;
                Ok(Some(format!("🔁 Repeat mode: <code>{}</code>", mode.label())))
            }

            "shuffle" => {
                let chat_id = self.resolve_target_chat(None, msg_chat_id).await?;
                let n = self.player.shuffle(chat_id).await;
                Ok(Some(format!("🔀 Shuffled <b>{n}</b> queued tracks.")))
            }

            "queue" | "q" => {
                let chat_id = self.resolve_target_chat(args.first().copied(), msg_chat_id).await?;
                Ok(Some(self.player.queue_html(chat_id).await))
            }

            "np" | "now" => {
                let chat_id = self.resolve_target_chat(args.first().copied(), msg_chat_id).await?;
                Ok(Some(self.player.now_playing_html(chat_id).await))
            }

            "rm" | "remove" => {
                let idx: usize = args
                    .first()
                    .context("Usage: rm <queue_number>")?
                    .parse()
                    .context("queue_number must be a positive integer")?;
                let chat_id = self.resolve_target_chat(None, msg_chat_id).await?;
                let removed = self.player.remove_at(chat_id, idx).await?;
                Ok(Some(format!(
                    "🗑 Removed #{idx}: <b>{}</b>",
                    escape_html(&removed.title)
                )))
            }

            "move" | "mv" => {
                let from: usize = args
                    .first()
                    .context("Usage: move <from> <to>")?
                    .parse()
                    .context("invalid `from` index")?;
                let to: usize = args
                    .get(1)
                    .context("Usage: move <from> <to>")?
                    .parse()
                    .context("invalid `to` index")?;
                let chat_id = self.resolve_target_chat(None, msg_chat_id).await?;
                let title = self.player.move_track(chat_id, from, to).await?;
                Ok(Some(format!(
                    "↕️ Moved <b>{}</b> from #{from} to #{to}",
                    escape_html(&title)
                )))
            }

            "clear" => {
                let chat_id = self.resolve_target_chat(None, msg_chat_id).await?;
                let n = self.player.clear_queue(chat_id).await;
                Ok(Some(format!("🧹 Cleared <b>{n}</b> queued tracks.")))
            }

            "mute" => {
                let chat_id = self.resolve_target_chat(args.first().copied(), msg_chat_id).await?;
                self.player.mute(chat_id).await?;
                Ok(Some(format!("🔇 Muted in <code>{chat_id}</code>")))
            }

            "unmute" => {
                let chat_id = self.resolve_target_chat(args.first().copied(), msg_chat_id).await?;
                self.player.unmute(chat_id).await?;
                Ok(Some(format!("🔊 Unmuted in <code>{chat_id}</code>")))
            }

            "vol" | "volume" => {
                let vol: i32 = args
                    .first()
                    .context("Usage: vol <1..200> [user_id]")?
                    .parse()
                    .context("volume must be an integer (1..200)")?;
                let user_id = match args.get(1) {
                    Some(raw) => self.resolve_chat_arg(raw).await?,
                    None => self.self_user_id,
                };
                let chat_id = self.resolve_target_chat(None, msg_chat_id).await?;
                self.player.set_volume(chat_id, user_id, vol).await?;
                Ok(Some(format!(
                    "🎚 Set volume of <code>{user_id}</code> in <code>{chat_id}</code> to <b>{}%</b>",
                    vol.clamp(1, 200)
                )))
            }

            "stop" => {
                let chat_id = self.resolve_target_chat(args.first().copied(), msg_chat_id).await?;
                let leave = !self.recorder.is_recording(chat_id).await;
                self.player.stop(chat_id, leave).await?;
                if leave {
                    Ok(Some(format!("⏹ Stopped player and left <code>{chat_id}</code>")))
                } else {
                    Ok(Some(format!(
                        "⏹ Stopped player in <code>{chat_id}</code> (stayed in call for active recorder)"
                    )))
                }
            }

            // ================= RECORDER COMMANDS =================
            "rec" | "record" => {
                let chat_id = self
                    .resolve_target_chat(args.first().copied(), msg_chat_id)
                    .await?;
                let mut listen_user_ids = Vec::new();
                for &raw_uid in args.iter().skip(1) {
                    listen_user_ids.push(self.resolve_chat_arg(raw_uid).await?);
                }
                let send_to = self.control.send_to_chat_id.or(msg_chat_id);
                self.recorder
                    .start_per_speaker(chat_id, send_to, listen_user_ids.clone())
                    .await?;
                *self.active_chat_id.lock().await = Some(chat_id);

                let filter_str = if listen_user_ids.is_empty() {
                    "<b>all speakers</b>".to_string()
                } else {
                    format!(
                        "<code>{}</code>",
                        listen_user_ids
                            .iter()
                            .map(ToString::to_string)
                            .collect::<Vec<_>>()
                            .join(", ")
                    )
                };
                let upload_str = match send_to {
                    Some(id) => format!("<code>{id}</code>"),
                    None => "<i>local only</i>".to_string(),
                };
                Ok(Some(format!(
                    "🔴 <b>Recording started</b> (per-SSRC) in <code>{chat_id}</code>\n👥 Filter: {filter_str}\n📤 Upload target: {upload_str}"
                )))
            }

            "recfile" => {
                let output = args
                    .first()
                    .copied()
                    .context("Usage: recfile <output.ogg|output.wav|output.mp3> [chat_id]")?;
                let chat_id = self
                    .resolve_target_chat(args.get(1).copied(), msg_chat_id)
                    .await?;
                let path = PathBuf::from(output);
                self.recorder.start_mixed_file(chat_id, path.clone()).await?;
                *self.active_chat_id.lock().await = Some(chat_id);
                Ok(Some(format!(
                    "🔴 <b>Mixed recording started</b> in <code>{chat_id}</code> -> <code>{}</code>",
                    escape_html(&path.display().to_string())
                )))
            }

            "recstop" => {
                let chat_id = self.resolve_target_chat(args.first().copied(), msg_chat_id).await?;
                let leave = !self.player.is_active(chat_id).await;
                let was_running = self.recorder.stop(chat_id, leave).await?;
                if !was_running {
                    return Ok(Some(format!(
                        "ℹ️ Recorder is not running in <code>{chat_id}</code>."
                    )));
                }
                if leave {
                    Ok(Some(format!(
                        "⏹ Recording stopped, buffers flushed, left <code>{chat_id}</code>."
                    )))
                } else {
                    Ok(Some(format!(
                        "⏹ Recording stopped and buffers flushed in <code>{chat_id}</code> (player still active)."
                    )))
                }
            }

            // ================= GENERAL CALL COMMANDS =================
            "participants" | "who" => {
                let chat_id = self.resolve_target_chat(args.first().copied(), msg_chat_id).await?;
                let participants = self.calls.get_participants(chat_id).await?;
                if participants.is_empty() {
                    return Ok(Some(format!("👥 No participants in <code>{chat_id}</code>.")));
                }
                let mut lines = vec![format!(
                    "👥 <b>Participants in <code>{chat_id}</code> ({}):</b>",
                    participants.len()
                )];
                for p in participants {
                    let pid = peer_to_bot_api_id(&p.peer);
                    let ssrc = p.source as u32;
                    let muted = if p.muted { "🔇" } else { "🎙" };
                    lines.push(format!("{muted} <code>{pid}</code> (SSRC <code>{ssrc}</code>)"));
                }
                Ok(Some(lines.join("\n")))
            }

            "status" => {
                let chat_id = self.resolve_target_chat(args.first().copied(), msg_chat_id).await?;
                let np = self.player.now_playing_html(chat_id).await;
                let rec = match self.recorder.status(chat_id).await {
                    Some(s) => {
                        let mode_str = match s.mode {
                            RecordingMode::PerSpeakerSsrc => "per-SSRC".to_string(),
                            RecordingMode::MixedFile(p) => format!("mixed file ({})", p.display()),
                        };
                        let filter = if s.listen_user_ids.is_empty() {
                            "all".to_string()
                        } else {
                            format!("{} user(s)", s.listen_user_ids.len())
                        };
                        let dest = s
                            .send_to_chat_id
                            .map(|id| id.to_string())
                            .unwrap_or_else(|| "local only".to_string());
                        format!(
                            "🔴 <b>Recorder (<code>{}</code>):</b> <code>{}</code>\nSpeakers mapped: <b>{}</b> | Filter: <code>{filter}</code> | Upload: <code>{dest}</code> | Flushed: <b>{}</b>",
                            s.chat_id,
                            escape_html(&mode_str),
                            s.known_speakers,
                            s.segments_flushed
                        )
                    }
                    None => "⚪ <b>Recorder:</b> idle".to_string(),
                };
                Ok(Some(format!(
                    "📡 <b>Voice Chat <code>{chat_id}</code></b>\n\n{np}\n\n{rec}"
                )))
            }

            "leave" => {
                let chat_id = self.resolve_target_chat(args.first().copied(), msg_chat_id).await?;
                let _ = self.recorder.stop(chat_id, false).await;
                let _ = self.player.stop(chat_id, true).await;
                Ok(Some(format!("👋 Left voice chat <code>{chat_id}</code>.")))
            }

            _ => Ok(None),
        }
    }

    async fn resolve_track_from_command(
        &self,
        rest: &str,
        tg_msg: Option<&IncomingMessage>,
        sender_id: Option<i64>,
    ) -> Result<Track> {
        if !rest.is_empty() {
            return Ok(Track::from_source(rest, None, sender_id, false));
        }

        // If invoked from Telegram without a path/URL, check the message itself or its replied-to message for audio/media.
        let Some(msg) = tg_msg else {
            anyhow::bail!("Usage: play <file_path | url> (or reply to an audio/voice message in Telegram)");
        };

        let media_msg = if msg.document().is_some() {
            Some(msg.clone())
        } else {
            msg.get_reply_with(&self.client).await.ok().flatten()
        };

        let Some(target_msg) = media_msg else {
            anyhow::bail!("Pass a file path/URL or reply to an audio/voice/video message.");
        };

        let doc = target_msg
            .document()
            .context("Replied message has no downloadable audio/media attachment.")?;

        let downloads_dir = self.player.downloads_dir();
        tokio::fs::create_dir_all(downloads_dir).await?;

        let orig_name = doc
            .file_name()
            .map(|n| n.to_string())
            .unwrap_or_else(|| format!("tg_audio_{}.ogg", target_msg.id()));
        let safe_name = sanitize_filename(&orig_name);
        let dest = downloads_dir.join(format!("{}_{safe_name}", target_msg.id()));

        let mut file = tokio::fs::File::create(&dest).await?;
        let bytes = target_msg
            .download(&mut file)
            .await
            .context("Failed to download Telegram media attachment")?;

        info!(
            "Downloaded attachment '{}' ({} KB) -> {}",
            orig_name,
            bytes / 1024,
            dest.display()
        );

        Ok(Track::from_source(
            dest.to_string_lossy().into_owned(),
            Some(orig_name),
            sender_id,
            true,
        ))
    }
}

pub fn peer_to_bot_api_id(peer: &tl::enums::Peer) -> i64 {
    match peer {
        tl::enums::Peer::User(u) => u.user_id,
        tl::enums::Peer::Chat(c) => -c.chat_id,
        tl::enums::Peer::Channel(c) => -(1_000_000_000_000 + c.channel_id),
    }
}

fn sanitize_filename(name: &str) -> String {
    name.chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || matches!(c, '.' | '-' | '_') {
                c
            } else {
                '_'
            }
        })
        .collect()
}

fn strip_basic_html(html: &str) -> String {
    let mut out = String::with_capacity(html.len());
    let mut in_tag = false;
    for ch in html.chars() {
        match ch {
            '<' => in_tag = true,
            '>' => in_tag = false,
            _ if !in_tag => out.push(ch),
            _ => {}
        }
    }
    out.replace("&amp;", "&")
        .replace("&lt;", "<")
        .replace("&gt;", ">")
}

fn help_html(p: &str) -> String {
    format!(
        "🎛 <b>TGV4F Rust — Recorder &amp; Player</b>\n\n\
         <b>Target</b>\n\
         <code>{p}join [chat_id|@user]</code> — join voice chat\n\
         <code>{p}use &lt;chat_id|@user&gt;</code> — set active voice chat without joining\n\
         <code>{p}status</code> | <code>{p}participants</code> | <code>{p}leave</code>\n\n\
         <b>Player</b>\n\
         <code>{p}play &lt;path|url&gt;</code> (or reply to audio) — play / enqueue\n\
         <code>{p}playnow &lt;path|url&gt;</code> — interrupt &amp; play immediately\n\
         <code>{p}pause</code> | <code>{p}resume</code> | <code>{p}skip [n]</code> | <code>{p}stop</code>\n\
         <code>{p}seek &lt;SS|MM:SS|+15|-10&gt;</code> — seek track\n\
         <code>{p}repeat [off|one|all]</code> | <code>{p}shuffle</code>\n\
         <code>{p}queue</code> | <code>{p}np</code> | <code>{p}rm &lt;#&gt;</code> | <code>{p}move &lt;from&gt; &lt;to&gt;</code> | <code>{p}clear</code>\n\
         <code>{p}mute</code> | <code>{p}unmute</code> | <code>{p}vol &lt;1..200&gt; [user_id]</code>\n\n\
         <b>Recorder (can run simultaneously with Player!)</b>\n\
         <code>{p}rec [chat_id|-] [user_ids...]</code> — per-speaker SSRC + VAD recording\n\
         <code>{p}recfile &lt;file.ogg|wav|mp3&gt; [chat_id]</code> — mixed-room recording\n\
         <code>{p}recstop</code> — flush buffers &amp; stop recording"
    )
}
