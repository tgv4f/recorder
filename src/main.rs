mod audio;
mod commands;
mod config;
mod player;
mod recorder;

use std::io::BufRead;
use std::path::PathBuf;
use std::sync::Arc;

use anyhow::Result;
use ferogram::filters::Dispatcher;
use ferogram::{Client, update::Update};
use tgcalls::{AudioQuality, Calls, GroupEvent};
use tracing::{error, info, warn};

use crate::commands::AppContext;
use crate::config::AppConfig;
use crate::player::PlayerManager;
use crate::recorder::RecorderManager;

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info,ferogram=warn")),
        )
        .init();

    let config_path = std::env::args()
        .nth(1)
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("config.toml"));

    let cfg = AppConfig::load(&config_path)?;
    info!("Loaded config from {}", config_path.display());

    let session_str = cfg.session.path.to_string_lossy().into_owned();
    let (client, shutdown) = Client::builder()
        .api_id(cfg.session.api_id)
        .api_hash(&cfg.session.api_hash)
        .session(&session_str)
        .connect_and_login()
        .await?;

    let me = client.get_me().await?;
    info!(
        "Logged in as {} (id={})",
        me.first_name.as_deref().unwrap_or("?"),
        me.id
    );

    let calls = Calls::builder(client.clone())
        .audio(AudioQuality::new(
            cfg.recorder.sample_rate,
            cfg.recorder.channels,
            None,
        ))
        .build();

    let recorder = RecorderManager::new(client.clone(), calls.clone(), cfg.recorder.clone(), me.id);
    let player = PlayerManager::new(calls.clone(), cfg.player.clone(), me.id);

    // Wire native ntgcalls decoded incoming frames -> Recorder (non-blocking).
    {
        let rec_frames = recorder.clone();
        calls.on_frames(move |chat_id, mode, device, frames| {
            rec_frames.handle_frames(chat_id.get(), mode, device, frames);
        });
    }

    // Wire group call events -> Player auto-advance & Recorder participant SSRC updates.
    {
        let player_ev = player.clone();
        let rec_ev = recorder.clone();
        calls.on_event(move |chat_id, event| {
            let cid = chat_id.get();
            match event {
                GroupEvent::StreamEnded(stream_type, device) => {
                    let p = player_ev.clone();
                    tokio::spawn(async move {
                        p.handle_stream_ended(cid, stream_type, device).await;
                    });
                }
                GroupEvent::ParticipantUpdate { .. } => {
                    rec_ev.notify_participant_update(cid);
                }
                GroupEvent::Left | GroupEvent::Ended => {
                    warn!("[{cid}] Call ended or removed from voice chat");
                    let p = player_ev.clone();
                    let r = rec_ev.clone();
                    tokio::spawn(async move {
                        let _ = r.stop(cid, false).await;
                        let _ = p.stop(cid, false).await;
                    });
                }
                _ => {}
            }
        });
    }

    let idle_monitor = player.spawn_idle_monitor(recorder.clone());

    let ctx = AppContext::new(
        client.clone(),
        calls.clone(),
        recorder.clone(),
        player.clone(),
        cfg.control.clone(),
        me.id,
    );

    // Spawn interactive terminal CLI so you can control recorder & player directly from stdout/stdin.
    let cli_ctx = ctx.clone();
    let (cli_tx, mut cli_rx) = tokio::sync::mpsc::unbounded_channel::<String>();
    std::thread::spawn(move || {
        for line in std::io::stdin().lock().lines().map_while(Result::ok) {
            if cli_tx.send(line).is_err() {
                break;
            }
        }
    });
    let cli_task = tokio::spawn(async move {
        println!("TGV4F Rust ready! Type `help` for CLI commands, or send commands in Telegram.");
        while let Some(line) = cli_rx.recv().await {
            if matches!(line.trim(), "quit" | "exit") {
                break;
            }
            if let Some(reply) = cli_ctx.handle_cli_line(&line).await {
                println!("{reply}");
            }
        }
    });

    // Main Telegram update loop + graceful Ctrl+C shutdown.
    let mut updates = client.stream_updates();
    let tg_ctx = ctx.clone();
    let mut calls_dp = Dispatcher::new();
    calls_dp.middleware(calls.clone());
    let calls_dp = Arc::new(calls_dp);

    tokio::select! {
        _ = tokio::signal::ctrl_c() => {
            info!("Ctrl+C received — shutting down gracefully...");
        }
        _ = async move {
            while let Some(upd) = updates.next().await {
                match upd {
                    Update::NewMessage(msg) => {
                        let c = tg_ctx.clone();
                        tokio::spawn(async move {
                            c.handle_telegram_message(msg).await;
                        });
                    }
                    other => {
                        let dp = calls_dp.clone();
                        tokio::spawn(async move {
                            dp.dispatch(other).await;
                        });
                    }
                }
            }
        } => {
            warn!("Telegram update stream ended");
        }
    }

    idle_monitor.abort();
    cli_task.abort();

    // Flush all open recorder buffers before disconnecting.
    recorder.stop_all(false).await;
    for chat_id in player.active_chats().await {
        if let Err(e) = player.stop(chat_id, true).await {
            error!("Error stopping player in {chat_id}: {e}");
        }
    }
    for chat_id in recorder.active_chats().await {
        let _ = calls.leave(chat_id).await;
    }

    drop(shutdown);
    info!("Shutdown complete.");
    Ok(())
}
