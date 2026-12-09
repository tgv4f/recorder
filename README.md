# TGV4F — Voice Chat Recorder & Player (Rust)

Rust rewrite & prototype of **Telegram: Voice for Fun**, combining a **per-speaker SSRC voice chat recorder** and a **full-featured voice chat player** that can run **simultaneously** in the same Telegram voice chat.

Built on [`tgcalls`](https://crates.io/crates/tgcalls) (`ntgcalls` v4 + `ferogram`).

> Legacy Python recorder is archived at [tgv4f/recorder-py](https://github.com/tgv4f/recorder-py).

## Features

### Recorder
- **Per-speaker SSRC isolation:** maps WebRTC SSRCs to Telegram user/channel IDs (`get_participants` + live participant updates).
- **RMS silence detection & smart segmentation:** skips leading silence, flushes utterances on silence pause, max segment duration, or stale frames, and trims trailing silence cleanly.
- **Mixed-room direct recording (`!recfile`):** single-file recording of the whole voice chat (`.ogg`, `.wav`, `.mp3`, etc.).
- **Dual output:** saves audio segments locally (`recordings/<chat_id>/user_<id>/...`) and optionally uploads directly to Telegram (as native Voice notes when `ffmpeg` is on `PATH` for OGG/Opus, or pure-Rust WAV fallback with zero external dependencies).
- **Speaker filtering:** record everyone or restrict to specific Telegram user IDs.

### Player
- **Queue & playback controls:** `!play` / `!add`, `!playnow`, `!pause`, `!resume`, `!skip [n]`, `!stop`.
- **Telegram attachments, local files, and URLs:** pass a file path/URL or reply to any audio/voice/video message in Telegram to download and queue it.
- **Seeking:** absolute (`!seek 1:30`, `!seek 90`) and relative (`!seek +15`, `!seek -10`).
- **Queue management:** `!queue`, `!np` (with live Unicode progress bar), `!repeat [off|one|all]`, `!shuffle`, `!rm <#>`, `!move <from> <to>`, `!clear`.
- **Call controls & auto-idle:** `!mute`, `!unmute`, `!vol <1..200> [user_id]`, automatic leave when voice chat is empty.
- **Simultaneous recording + playback:** stopping the player keeps an active recording alive (and vice versa).

### Dual Interface
Control everything either via **Telegram commands** (`!help`) or directly from the **interactive terminal CLI** (`help`).

## Quick Start

1. Copy the sample config and fill in your Telegram `api_id` and `api_hash` (from https://my.telegram.org):
   ```powershell
   copy config.sample.toml config.toml
   ```
2. Run:
   ```powershell
   cargo run
   ```
3. On first run, `ferogram` will prompt for your phone number / login code and save the session file.

## Commands

| Command | Description |
|---|---|
| `!join [chat_id\|@user]` | Join voice chat and set it as active |
| `!use <chat_id\|@user>` | Set active target voice chat without joining |
| `!play <path\|url>` (or reply) | Play immediately or add to queue |
| `!playnow <path\|url>` | Interrupt current track and play now |
| `!pause` / `!resume` | Pause / resume playback |
| `!skip [n]` | Skip current (or N) tracks |
| `!seek <SS\|MM:SS\|+15\|-10>` | Seek within current track |
| `!repeat [off\|one\|all]` | Cycle or set repeat mode |
| `!shuffle` | Shuffle upcoming queue |
| `!queue` / `!np` | Show queue / now playing with progress bar |
| `!rm <#>` / `!move <from> <to>` / `!clear` | Edit queue |
| `!mute` / `!unmute` / `!vol <1..200> [user]` | Audio controls |
| `!rec [chat_id\|-] [user_ids...]` | Start per-SSRC segmented recording |
| `!recfile <out.ogg\|wav\|mp3> [chat_id]` | Start mixed-room recording |
| `!recstop` | Flush buffers & stop recording |
| `!status` / `!participants` / `!leave` | Inspect or leave voice chat |
