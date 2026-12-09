use std::process::Stdio;
use tokio::io::AsyncWriteExt;
use tokio::process::Command;

/// Encoded audio payload ready to save on disk or upload to Telegram.
#[derive(Debug, Clone)]
pub struct EncodedAudio {
    pub bytes: Vec<u8>,
    pub extension: &'static str,
    pub duration_secs: f64,
}

/// Computes normalized RMS amplitude in `[0.0, 1.0]` for signed 16-bit little-endian PCM.
pub fn pcm_s16le_rms(pcm: &[u8]) -> f32 {
    let sample_count = pcm.len() / 2;
    if sample_count == 0 {
        return 0.0;
    }

    let mut sum_sq: f64 = 0.0;
    for chunk in pcm.chunks_exact(2) {
        let sample = i16::from_le_bytes([chunk[0], chunk[1]]) as f64 / 32768.0;
        sum_sq += sample * sample;
    }

    (sum_sq / sample_count as f64).sqrt() as f32
}

/// Computes PCM duration in seconds for s16le audio.
pub fn pcm_duration_secs(byte_len: usize, sample_rate: u32, channels: u8) -> f64 {
    let bytes_per_sec = sample_rate as f64 * channels as f64 * 2.0;
    if bytes_per_sec <= 0.0 {
        return 0.0;
    }
    byte_len as f64 / bytes_per_sec
}

/// Wraps raw s16le PCM bytes into a standard 44-byte RIFF/WAVE container (pure Rust).
pub fn encode_wav_s16le(pcm: &[u8], sample_rate: u32, channels: u8) -> Vec<u8> {
    let bits_per_sample: u16 = 16;
    let channels_u16 = channels as u16;
    let byte_rate = sample_rate * channels_u16 as u32 * (bits_per_sample as u32 / 8);
    let block_align = channels_u16 * (bits_per_sample / 8);
    let data_len = pcm.len().min(u32::MAX as usize - 36) as u32;
    let riff_len = 36 + data_len;

    let mut out = Vec::with_capacity(44 + data_len as usize);
    out.extend_from_slice(b"RIFF");
    out.extend_from_slice(&riff_len.to_le_bytes());
    out.extend_from_slice(b"WAVE");
    out.extend_from_slice(b"fmt ");
    out.extend_from_slice(&16u32.to_le_bytes()); // PCM fmt chunk size
    out.extend_from_slice(&1u16.to_le_bytes()); // AudioFormat = 1 (PCM)
    out.extend_from_slice(&channels_u16.to_le_bytes());
    out.extend_from_slice(&sample_rate.to_le_bytes());
    out.extend_from_slice(&byte_rate.to_le_bytes());
    out.extend_from_slice(&block_align.to_le_bytes());
    out.extend_from_slice(&bits_per_sample.to_le_bytes());
    out.extend_from_slice(b"data");
    out.extend_from_slice(&data_len.to_le_bytes());
    out.extend_from_slice(&pcm[..data_len as usize]);
    out
}

/// Encodes s16le PCM to OGG/Opus via `ffmpeg` if requested and available,
/// otherwise falls back cleanly to pure-Rust WAV.
pub async fn encode_segment(
    pcm: &[u8],
    sample_rate: u32,
    channels: u8,
    prefer_opus: bool,
) -> EncodedAudio {
    let duration_secs = pcm_duration_secs(pcm.len(), sample_rate, channels);

    if prefer_opus && let Some(ogg) = try_encode_ogg_opus_ffmpeg(pcm, sample_rate, channels).await {
        return EncodedAudio {
            bytes: ogg,
            extension: "ogg",
            duration_secs,
        };
    }

    EncodedAudio {
        bytes: encode_wav_s16le(pcm, sample_rate, channels),
        extension: "wav",
        duration_secs,
    }
}

async fn try_encode_ogg_opus_ffmpeg(
    pcm: &[u8],
    sample_rate: u32,
    channels: u8,
) -> Option<Vec<u8>> {
    let mut child = Command::new("ffmpeg")
        .args([
            "-hide_banner",
            "-loglevel",
            "error",
            "-f",
            "s16le",
            "-ar",
            &sample_rate.to_string(),
            "-ac",
            &channels.to_string(),
            "-i",
            "pipe:0",
            "-c:a",
            "libopus",
            "-b:a",
            "64k",
            "-vbr",
            "on",
            "-application",
            "voip",
            "-f",
            "ogg",
            "pipe:1",
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .ok()?;

    if let Some(mut stdin) = child.stdin.take() {
        let _ = stdin.write_all(pcm).await;
        let _ = stdin.shutdown().await;
    }

    let output = child.wait_with_output().await.ok()?;
    if output.status.success() && !output.stdout.is_empty() {
        Some(output.stdout)
    } else {
        None
    }
}

/// Formats seconds into `MM:SS` or `HH:MM:SS`.
pub fn format_duration(total_secs: u64) -> String {
    let hours = total_secs / 3600;
    let minutes = (total_secs % 3600) / 60;
    let seconds = total_secs % 60;
    if hours > 0 {
        format!("{hours:02}:{minutes:02}:{seconds:02}")
    } else {
        format!("{minutes:02}:{seconds:02}")
    }
}

/// Builds a compact Unicode progress bar, e.g. `[████░░░░░░]`.
pub fn progress_bar(elapsed_secs: u64, total_secs: Option<u64>, width: usize) -> String {
    let Some(total) = total_secs.filter(|&t| t > 0) else {
        return "[LIVE]".to_string();
    };
    let ratio = (elapsed_secs as f64 / total as f64).clamp(0.0, 1.0);
    let filled = (ratio * width as f64).round() as usize;
    let empty = width.saturating_sub(filled);
    format!("[{}{}]", "█".repeat(filled), "░".repeat(empty))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rms_of_silence_is_zero() {
        let silence = vec![0u8; 960 * 4];
        assert_eq!(pcm_s16le_rms(&silence), 0.0);
    }

    #[test]
    fn rms_of_full_scale_square_wave_is_near_one() {
        let mut pcm = Vec::with_capacity(200);
        for i in 0..100 {
            let sample: i16 = if i % 2 == 0 { 32767 } else { -32767 };
            pcm.extend_from_slice(&sample.to_le_bytes());
        }
        let rms = pcm_s16le_rms(&pcm);
        assert!(rms > 0.99 && rms <= 1.0, "unexpected rms: {rms}");
    }

    #[test]
    fn wav_header_is_valid() {
        let pcm = vec![1u8, 2, 3, 4, 5, 6, 7, 8];
        let wav = encode_wav_s16le(&pcm, 48_000, 2);
        assert_eq!(&wav[0..4], b"RIFF");
        assert_eq!(&wav[8..12], b"WAVE");
        assert_eq!(&wav[36..40], b"data");
        assert_eq!(wav.len(), 44 + pcm.len());
    }

    #[test]
    fn format_duration_works() {
        assert_eq!(format_duration(65), "01:05");
        assert_eq!(format_duration(3661), "01:01:01");
    }
}
