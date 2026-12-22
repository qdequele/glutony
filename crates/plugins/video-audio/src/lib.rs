//! `video_audio_extractor`: pull the audio out of a video (or re-encode an audio
//! file) as 16 kHz mono 16-bit WAV, ready for a speech-to-text step.
//!
//! # Why no ffmpeg
//!
//! SPEC §15 item 22 assumed an ffmpeg-based gRPC container. This implementation is
//! 100% Rust — [`symphonia`] demuxes and decodes, [`rubato`] resamples and [`hound`]
//! encodes — so the media path needs no subprocess, no shared libraries and no extra
//! container. The trade-off is codec coverage: symphonia handles the containers and
//! codecs listed in [`SUPPORTED`], which covers the overwhelming majority of MP4,
//! WebM, MKV and OGG files, but not AC-3/E-AC-3 or Opus-in-MP4. A file symphonia
//! cannot decode fails with a non-retryable error naming the codec, so the operator
//! knows to transcode it or register a gRPC plugin under the same name instead.
//!
//! # Output
//!
//! One [`PluginOutput::Bytes`] holding a RIFF/WAV file: 16-bit signed PCM, mono,
//! 16 kHz by default. That is what speech-to-text endpoints want, and it keeps the
//! payload roughly 5.5× smaller than 44.1 kHz stereo, which matters because the next
//! step uploads it over HTTP.
//!
//! # Memory
//!
//! Decoding, downmixing, resampling and encoding run as one streaming pass, a
//! packet at a time, so memory follows the input file plus the WAV being written,
//! not the decoded source PCM. A two-hour 48 kHz stereo track is never held as
//! gigabytes of f32 samples.
//!
//! The output still grows with the audio's length, so it is bounded too: with
//! `max_duration_secs` unset (or `null`), audio longer than
//! [`DEFAULT_MAX_DURATION_SECS`] (four hours) fails the step with a non-retryable
//! error instead of being truncated. An explicit `max_duration_secs` keeps the first
//! that many seconds, and may be larger than the default. Whatever the duration, the
//! WAV may take at most the worker's decode limit ([`DecodeLimits::max_decoded_bytes`],
//! `PARSER_MAX_DECODED_MB`), and its bytes are drawn from the worker's shared memory
//! before they are written.
//!
//! A media header is the uploader's claim, so what it declares is checked before
//! anything is sized from it: the source rate ([`MIN_SOURCE_RATE`] to
//! [`MAX_SOURCE_RATE`]), the channel count ([`MAX_CHANNELS`]), the resampler's block,
//! the size of a packet, and the codebooks of a Vorbis stream.
//!
//! # Usage reporting
//!
//! The step records no usage units. The decode is local and costs no third-party
//! money, and `whisper_transcriber` downstream reports the `audio_seconds` it was
//! billed for: reporting the decoded length here too would count every video's audio
//! twice in the usage aggregates, which sum `audio_seconds` over all steps. The
//! decoded length is still logged with each extraction.

use std::io::Cursor;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use meili_ingest_plugin_sdk::limits::DecodeBudget;
use meili_ingest_plugin_sdk::prelude::*;
use meili_ingest_plugin_sdk::{DecodeLimits, MemoryLease};
use rubato::audioadapter_buffers::owned::InterleavedOwned;
use rubato::{Fft, FixedSync, Indexing, Resampler};
use serde::{Deserialize, Serialize};
use symphonia::core::audio::GenericAudioBufferRef;
use symphonia::core::codecs::CodecParameters;
use symphonia::core::codecs::audio::well_known::CODEC_ID_VORBIS;
use symphonia::core::codecs::audio::{AudioCodecParameters, AudioDecoderOptions};
use symphonia::core::errors::Error as SymphoniaError;
use symphonia::core::formats::probe::Hint;
use symphonia::core::formats::{FormatOptions, TrackType};
use symphonia::core::io::{BitReaderRtl, MediaSourceStream, ReadBitsRtl};
use symphonia::core::meta::MetadataOptions;

/// Plugin name referenced by `steps[].plugin`.
pub const NAME: &str = "video_audio_extractor";

/// Default output sample rate: what speech-to-text models expect.
pub const DEFAULT_SAMPLE_RATE: u32 = 16_000;

/// Longest audio decoded when `max_duration_secs` is not set: four hours. Longer
/// audio fails the step rather than being truncated, so a decompression bomb or an
/// unexpectedly long recording cannot grow the output without bound.
pub const DEFAULT_MAX_DURATION_SECS: u64 = 4 * 3_600;

/// Containers and codecs this plugin can decode, for error messages and docs.
pub const SUPPORTED: &str = "containers MP4/MOV, MKV/WebM, OGG, WAV, FLAC, AIFF, CAF \
                             and codecs AAC-LC, MP1/MP2/MP3, ALAC, FLAC, Vorbis, PCM, ADPCM";

/// Check the cancellation flag this often (in decoded packets).
const CANCEL_CHECK_EVERY: usize = 64;

/// Resampler chunk size. 1024 frames balances FFT cost against latency.
const RESAMPLE_CHUNK: usize = 1024;

/// Lowest source rate decoded. Telephony starts at 8 kHz; nothing with speech in it is
/// sampled below this.
pub const MIN_SOURCE_RATE: u32 = 1_000;

/// Highest source rate decoded: 768 kHz, the top rate of any audio interface. The
/// resampler's block can span a full second of source audio, so its size follows this
/// header value.
pub const MAX_SOURCE_RATE: u32 = 768_000;

/// Most source channels decoded: a seventh-order ambisonic recording, the widest
/// layout in use, has 64. Containers can declare 65,535.
pub const MAX_CHANNELS: usize = 64;

/// Most samples (input plus output frames, times channels) in one resampler block.
/// The usual rates need a few thousand; a rate sharing no factor with the output rate
/// needs a second of audio, which still fits at 192 kHz in 8 channels.
const MAX_RESAMPLER_SAMPLES: u64 = 2_000_000;

/// Memory the resampler takes per sample of a block: the FFT tables, its scratch
/// buffers and [`StreamResampler`]'s own, all in f64.
const RESAMPLER_BYTES_PER_SAMPLE: u64 = 128;

/// Largest audio packet decoded. Compressed packets are a few KB and a raw PCM packet
/// holds a fraction of a second; a container can declare the whole file to be one, and
/// decoding expands a packet several times.
const MAX_PACKET_BYTES: usize = 4 * 1024 * 1024;

/// Memory one byte of a packet takes while it is decoded: 8-bit PCM becomes an f32 per
/// sample next to the decoder's own buffer.
const DECODED_BYTES_PER_PACKET_BYTE: u64 = 8;

/// Samples handed to the [`Sink`] at a time, so its f64 copies stay small however
/// large the packet is.
const PUSH_SAMPLES: usize = 64 * 1024;

/// Highest `max_frames_per_packet` passed on to a decoder, which allocates that much up
/// front and grows when a packet needs more.
const MAX_FRAMES_HINT: u64 = 65_536;

/// Most memory the codebooks of a Vorbis stream may take. libvorbis writes some forty
/// of them, under 2 MiB in all; a few KB of header can declare 256 of 16 MiB.
const MAX_VORBIS_CODEBOOK_BYTES: u64 = 32 * 1024 * 1024;

/// Most codec private data a track may carry. A Vorbis setup header, the largest of them,
/// takes some 4 KiB.
const MAX_CODEC_DATA_BYTES: usize = 1024 * 1024;

/// Memory a Vorbis codebook entry takes next to its vector: lookup table and builder.
const VORBIS_ENTRY_BYTES: u64 = 64;

/// Configuration accepted in a pipeline step's `config:` block.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct VideoAudioConfig {
    /// Output sample rate in Hz.
    pub sample_rate: u32,
    /// Downmix every channel into one. When false the source channel count is kept.
    pub mono: bool,
    /// Stop decoding after this many seconds of audio. Unset (or `null`) means
    /// [`DEFAULT_MAX_DURATION_SECS`], and audio longer than that fails the step.
    pub max_duration_secs: Option<u64>,
    /// Decode this track id instead of the container's default audio track.
    pub track: Option<u32>,
}

impl Default for VideoAudioConfig {
    fn default() -> Self {
        Self {
            sample_rate: DEFAULT_SAMPLE_RATE,
            mono: true,
            max_duration_secs: None,
            track: None,
        }
    }
}

impl VideoAudioConfig {
    fn parse(value: serde_json::Value) -> Result<Self, PluginError> {
        let cfg: Self = if value.is_null() {
            Self::default()
        } else {
            serde_json::from_value(value).map_err(PluginError::invalid_config)?
        };
        if cfg.sample_rate < 1_000 || cfg.sample_rate > 384_000 {
            return Err(PluginError::invalid_config(format!(
                "sample_rate must be between 1000 and 384000 Hz, got {}",
                cfg.sample_rate
            )));
        }
        if cfg.max_duration_secs == Some(0) {
            return Err(PluginError::invalid_config(
                "max_duration_secs must be greater than zero",
            ));
        }
        Ok(cfg)
    }

    /// How much audio this step decodes.
    fn duration_limit(&self) -> DurationLimit {
        match self.max_duration_secs {
            Some(secs) => DurationLimit::Truncate(secs),
            None => DurationLimit::Reject(DEFAULT_MAX_DURATION_SECS),
        }
    }
}

/// What happens to audio past a duration.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DurationLimit {
    /// An explicit `max_duration_secs`: keep the first this many seconds.
    Truncate(u64),
    /// The default ceiling: audio longer than this many seconds fails the step.
    Reject(u64),
}

/// Extracts a video's audio track as WAV.
#[derive(Debug, Clone, Copy, Default)]
pub struct VideoAudioExtractorPlugin {
    limits: DecodeLimits,
}

impl VideoAudioExtractorPlugin {
    /// Build the plugin.
    pub fn new() -> Self {
        Self::default()
    }

    /// Create the plugin with the worker's [`DecodeLimits`].
    pub fn with_limits(limits: DecodeLimits) -> Self {
        Self { limits }
    }
}

/// What one extraction may use.
#[derive(Debug, Clone, Default)]
struct Bounds {
    /// The worker's per-step limits; the output WAV counts as decoded bytes.
    decode: DecodeLimits,
    /// The step's share of the worker's memory.
    memory: MemoryLease,
}

/// What the blocking extraction returns to the async side.
#[derive(Debug)]
struct Extracted {
    /// The encoded WAV file.
    wav: Vec<u8>,
    /// Source channel count.
    channels: usize,
    /// Source sample rate.
    rate: u32,
    /// Source frames that went into the output (after `max_duration_secs`).
    source_frames: usize,
    /// Packets skipped because the decoder called them corrupt.
    skipped: usize,
}

#[async_trait]
impl Plugin for VideoAudioExtractorPlugin {
    fn manifest(&self) -> PluginManifest {
        PluginManifest::new(NAME, env!("CARGO_PKG_VERSION"))
            .description(
                "Decodes the audio track of a video or audio file and re-encodes it as \
                 16 kHz mono 16-bit WAV for speech-to-text. Pure Rust (symphonia), no ffmpeg.",
            )
            .accepts([InputKind::Bytes])
            .produces(OutputKind::Bytes)
            .config_schema(serde_json::json!({
                "$schema": "https://json-schema.org/draft/2020-12/schema",
                "type": "object",
                "additionalProperties": false,
                "properties": {
                    "sample_rate": {
                        "type": "integer",
                        "minimum": 1000,
                        "maximum": 384000,
                        "default": DEFAULT_SAMPLE_RATE,
                        "description": "Output sample rate in Hz."
                    },
                    "mono": {
                        "type": "boolean",
                        "default": true,
                        "description": "Downmix all channels to one."
                    },
                    "max_duration_secs": {
                        "type": ["integer", "null"],
                        "minimum": 1,
                        "default": null,
                        "description": "Keep only the first this many seconds. When unset (or null), audio longer than 14400 seconds (4 hours) fails the step."
                    },
                    "track": {
                        "type": ["integer", "null"],
                        "default": null,
                        "description": "Track id to decode instead of the default audio track."
                    }
                }
            }))
            .content_types([
                "video/mp4",
                "video/quicktime",
                "video/webm",
                "video/x-matroska",
                "audio/mpeg",
                "audio/mp4",
                "audio/wav",
                "audio/ogg",
                "audio/flac",
            ])
    }

    async fn execute(
        &self,
        ctx: &ActivityContext,
        input: PluginInput,
        config: serde_json::Value,
    ) -> Result<PluginOutput, PluginError> {
        let cfg = VideoAudioConfig::parse(config)?;
        let blob = input.into_bytes()?;
        let mime = blob
            .mime
            .split(';')
            .next()
            .unwrap_or("")
            .trim()
            .to_ascii_lowercase();
        if !(mime.starts_with("video/") || mime.starts_with("audio/")) {
            return Err(PluginError::invalid_input(format!(
                "{NAME} accepts audio/* or video/* content, got {:?}",
                blob.mime
            )));
        }
        if blob.data.is_empty() {
            return Err(PluginError::invalid_input("received an empty media file"));
        }
        ctx.check_cancelled()?;

        let stem = file_stem(blob.filename.as_deref());
        let origin = blob.origin.clone();
        let extension = extension(blob.filename.as_deref());
        ctx.heartbeat(format!("decoding {} bytes of {mime}", blob.data.len()));

        // Demuxing, decoding and resampling are CPU-bound and can run for minutes on a
        // long recording, so they happen on a blocking thread. The closure cannot touch
        // `ctx`, so it polls the shared cancellation flag instead.
        let cancelled = ctx.cancellation_flag();
        let data = blob.data;
        let mime_for_hint = mime.clone();
        let cfg_for_decode = cfg.clone();
        let limit = cfg.duration_limit();
        let bounds = Bounds {
            decode: self.limits,
            memory: ctx.memory().clone(),
        };
        let extracted = run_blocking(move || {
            extract(
                data,
                &mime_for_hint,
                extension.as_deref(),
                &cfg_for_decode,
                limit,
                &bounds,
                &cancelled,
            )
        })
        .await??;

        if extracted.skipped > 0 {
            tracing::warn!(
                plugin = NAME,
                skipped_packets = extracted.skipped,
                "skipped corrupt packets while decoding"
            );
        }
        ctx.check_cancelled()?;

        // No usage is recorded: decoding is local and costs no third-party money, and
        // the transcription step downstream reports the seconds it was billed for.
        // Reporting them here too would count every video's audio twice.
        let decoded_seconds = extracted.source_frames as f64 / f64::from(extracted.rate.max(1));

        let target_channels = if cfg.mono { 1 } else { extracted.channels };
        let sample_rate = cfg.sample_rate;
        let wav = extracted.wav;
        ctx.heartbeat(format!("encoded {} bytes of wav", wav.len()));
        tracing::info!(
            plugin = NAME,
            source_seconds = decoded_seconds,
            source_rate = extracted.rate,
            source_channels = extracted.channels,
            target_rate = sample_rate,
            target_channels,
            wav_bytes = wav.len(),
            "extracted audio"
        );
        // The extracted audio keeps the video's origin, so the transcript's ids are
        // tagged like the video's would be.
        Ok(PluginOutput::Bytes(
            Blob::new(wav, "audio/wav", Some(format!("{stem}.wav"))).with_origin(origin),
        ))
    }
}

/// Demux, decode, downmix, resample and WAV-encode in one streaming pass.
///
/// Each decoded packet goes straight through the downmix and the resampler into the
/// WAV writer, so memory follows the encoded output and the input file, not the
/// decoded source PCM: a long 48 kHz stereo track is never held in full as f32,
/// let alone in several copies.
fn extract(
    data: Vec<u8>,
    mime: &str,
    extension: Option<&str>,
    cfg: &VideoAudioConfig,
    limit: DurationLimit,
    bounds: &Bounds,
    cancelled: &Arc<AtomicBool>,
) -> Result<Extracted, PluginError> {
    let mss = MediaSourceStream::new(Box::new(Cursor::new(data)), Default::default());
    let mut hint = Hint::new();
    hint.mime_type(mime);
    if let Some(ext) = extension {
        hint.with_extension(ext);
    }

    let mut format = symphonia::default::get_probe()
        .probe(
            &hint,
            mss,
            FormatOptions::default(),
            MetadataOptions::default(),
        )
        .map_err(|e| {
            PluginError::non_retryable(format!(
                "cannot read this media container ({e}); {NAME} supports {SUPPORTED}"
            ))
        })?;

    let track = match cfg.track {
        Some(id) => format.tracks().iter().find(|t| t.id == id).ok_or_else(|| {
            PluginError::non_retryable(format!("no track with id {id} in this file"))
        })?,
        None => format
            .default_track(TrackType::Audio)
            .ok_or_else(|| PluginError::non_retryable("this file has no audio track"))?,
    };
    let track_id = track.id;
    let mut audio_params = match &track.codec_params {
        Some(CodecParameters::Audio(p)) => p.clone(),
        _ => {
            return Err(PluginError::non_retryable(
                "the selected track has no audio codec parameters; the container may be truncated",
            ));
        }
    };

    check_codec_params(&mut audio_params, cancelled)?;

    let mut decoder = symphonia::default::get_codecs()
        .make_audio_decoder(&audio_params, &AudioDecoderOptions::default())
        .map_err(|e| {
            PluginError::non_retryable(format!(
                "no decoder for this audio codec ({e}); {NAME} supports {SUPPORTED} — \
                 transcode the file or register a gRPC plugin named {NAME}"
            ))
        })?;

    let mut wav = Cursor::new(Vec::new());
    // The sink is built on the first decoded packet, once the source layout is known.
    let mut wav_slot = Some(&mut wav);
    let mut sink: Option<Sink<'_>> = None;
    let mut interleaved: Vec<f32> = Vec::new();
    let mut channels = 0usize;
    let mut rate = 0u32;
    let mut skipped = 0usize;
    let mut packets = 0usize;
    // Size of the largest packet decoded so far, whose buffers are leased and reused.
    let mut largest_packet = 0usize;
    // Every sample decoded, and the ones kept once `max_duration_secs` applies.
    let mut decoded_samples = 0usize;
    let mut kept_samples = 0usize;
    let mut keep_limit = usize::MAX;
    let truncate_secs = match limit {
        DurationLimit::Truncate(secs) => Some(secs),
        DurationLimit::Reject(_) => None,
    };
    let max_frames = truncate_secs
        .map(|secs| secs.saturating_mul(u64::from(audio_params.sample_rate.unwrap_or(48_000))));

    loop {
        if packets.is_multiple_of(CANCEL_CHECK_EVERY) && cancelled.load(Ordering::Relaxed) {
            return Err(PluginError::Cancelled);
        }
        packets += 1;

        let packet = match format.next_packet() {
            Ok(Some(p)) => p,
            Ok(None) => break,
            // A truncated file still yields whatever decoded cleanly.
            Err(SymphoniaError::IoError(e)) if e.kind() == std::io::ErrorKind::UnexpectedEof => {
                break;
            }
            Err(e) => {
                return Err(PluginError::non_retryable(format!(
                    "error reading the media stream: {e}"
                )));
            }
        };
        if packet.track_id != track_id {
            continue;
        }
        let packet_len = packet.data.len();
        check_packet(packet_len)?;
        if packet_len > largest_packet {
            let more = (packet_len - largest_packet) as u64 * DECODED_BYTES_PER_PACKET_BYTE;
            bounds.memory.grow_blocking(more)?;
            largest_packet = packet_len;
        }

        match decoder.decode(&packet) {
            Ok(buf) => {
                let spec = buf.spec();
                if channels == 0 {
                    channels = spec.channels().count();
                    rate = spec.rate();
                    check_source(rate, channels)?;
                }
                append_interleaved(&buf, &mut interleaved);
                decoded_samples += interleaved.len();
                if let DurationLimit::Reject(secs) = limit
                    && channels > 0
                    && (decoded_samples / channels) as u64 > secs.saturating_mul(u64::from(rate))
                {
                    return Err(PluginError::non_retryable(format!(
                        "the audio is longer than max_duration_secs ({secs} s, the default); \
                         set max_duration_secs to a larger value to extract all of it, or \
                         split the file"
                    )));
                }
                if channels > 0
                    && rate > 0
                    && let Some(out) = wav_slot.take()
                {
                    // Honour max_duration exactly: the loop stops at a packet boundary,
                    // so only the samples within the limit are passed on.
                    if let Some(max) = truncate_secs {
                        keep_limit =
                            (max.saturating_mul(u64::from(rate)) as usize).saturating_mul(channels);
                    }
                    sink = Some(Sink::new(out, channels, rate, cfg, bounds)?);
                }
                if let Some(sink) = sink.as_mut() {
                    let take = interleaved.len().min(keep_limit - kept_samples);
                    for part in interleaved[..take].chunks(PUSH_SAMPLES) {
                        sink.push(part)?;
                    }
                    kept_samples += take;
                }
            }
            // Corrupt packets are normal in streamed media: skip and keep going.
            Err(SymphoniaError::DecodeError(_)) => skipped += 1,
            Err(SymphoniaError::ResetRequired) => {
                decoder.reset();
                skipped += 1;
            }
            Err(e) => {
                return Err(PluginError::non_retryable(format!(
                    "audio decoding failed: {e}"
                )));
            }
        }

        if let Some(max) = max_frames
            && channels > 0
            && (decoded_samples / channels) as u64 >= max
        {
            break;
        }
    }

    let Some(sink) = sink.filter(|_| decoded_samples > 0) else {
        return Err(PluginError::non_retryable(format!(
            "decoded no audio from this file ({skipped} packets were corrupt); \
             {NAME} supports {SUPPORTED}"
        )));
    };
    sink.finish()?;

    Ok(Extracted {
        wav: wav.into_inner(),
        channels,
        rate,
        source_frames: kept_samples / channels,
        skipped,
    })
}

/// Refuse a source layout no real recording has. Both values are the uploader's, and
/// the resampler and the output are sized from them.
fn check_source(rate: u32, channels: usize) -> Result<(), PluginError> {
    check_channels(channels)?;
    if !(MIN_SOURCE_RATE..=MAX_SOURCE_RATE).contains(&rate) {
        return Err(PluginError::non_retryable(format!(
            "the file declares a sample rate of {rate} Hz; {NAME} decodes {MIN_SOURCE_RATE} to \
             {MAX_SOURCE_RATE} Hz. Check that the file is not corrupt, or re-encode it"
        )));
    }
    Ok(())
}

fn check_channels(channels: usize) -> Result<(), PluginError> {
    if channels > MAX_CHANNELS {
        return Err(PluginError::non_retryable(format!(
            "the file declares {channels} audio channels; {NAME} decodes at most \
             {MAX_CHANNELS}. Check that the file is not corrupt, or re-encode it with fewer"
        )));
    }
    Ok(())
}

/// Refuse a packet too large to be one.
fn check_packet(len: usize) -> Result<(), PluginError> {
    if len > MAX_PACKET_BYTES {
        return Err(PluginError::non_retryable(format!(
            "this file holds an audio packet of {len} bytes; the most decoded at once is \
             {MAX_PACKET_BYTES}. Re-encode the file with ordinary packets"
        )));
    }
    Ok(())
}

/// Check the container's claims about the track before a decoder allocates from them.
fn check_codec_params(
    params: &mut AudioCodecParameters,
    cancelled: &AtomicBool,
) -> Result<(), PluginError> {
    // The rate is only checked on the first packet: an MP4 entry cannot hold one above
    // 65,535 Hz, so its codec carries the real one.
    if let Some(channels) = &params.channels {
        check_channels(channels.count())?;
    }
    params.max_frames_per_packet = params
        .max_frames_per_packet
        .map(|frames| frames.min(MAX_FRAMES_HINT));
    if let Some(data) = &params.extra_data {
        if data.len() > MAX_CODEC_DATA_BYTES {
            return Err(PluginError::non_retryable(format!(
                "the audio track declares {} bytes of codec data; {NAME} reads at most \
                 {MAX_CODEC_DATA_BYTES}. Check that the file is not corrupt, or re-encode it",
                data.len()
            )));
        }
        if params.codec == CODEC_ID_VORBIS {
            check_vorbis_codebooks(data, cancelled)?;
        }
    }
    Ok(())
}

/// Bound the memory the codebooks of a Vorbis setup header unpack to.
///
/// The decoder caps one codebook at 16 MiB but not their sum, and a codebook costs a
/// few bytes to declare. The setup header follows the identification header, with or
/// without lacing around them, so it is looked up by its signature; every match is
/// measured, since only the decoder knows which one it reads. All of them share one
/// limit, which bounds the time this takes as well: an encoder writes the signature once.
fn check_vorbis_codebooks(headers: &[u8], cancelled: &AtomicBool) -> Result<(), PluginError> {
    const SETUP: &[u8] = b"\x05vorbis";
    let mut total = 0u64;
    for at in 0..headers.len().saturating_sub(SETUP.len()) {
        if !headers[at..].starts_with(SETUP) {
            continue;
        }
        let mut bits = BitReaderRtl::new(&headers[at + SETUP.len()..]);
        // A header that ends early or breaks the format fails the same way in the
        // decoder, having allocated no more than what was counted here.
        let count = bits.read_bits_leq32(8).map_or(0, |n| n + 1);
        for _ in 0..count {
            if cancelled.load(Ordering::Relaxed) {
                return Err(PluginError::Cancelled);
            }
            let (bytes, complete) = vorbis_codebook_size(&mut bits);
            total += bytes;
            if total > MAX_VORBIS_CODEBOOK_BYTES {
                return Err(PluginError::non_retryable(format!(
                    "the Vorbis setup header declares codebooks of more than {} MiB, far \
                     beyond what an encoder writes; the file is corrupt or hostile. Re-encode it",
                    MAX_VORBIS_CODEBOOK_BYTES / (1024 * 1024)
                )));
            }
            if !complete {
                break;
            }
        }
    }
    Ok(())
}

/// Read past one Vorbis codebook (Vorbis I, section 3.2.1). Returns the memory it
/// unpacks to and whether another one can follow.
fn vorbis_codebook_size(bits: &mut BitReaderRtl<'_>) -> (u64, bool) {
    let mut bytes = 0;
    let complete = skip_vorbis_codebook(bits, &mut bytes).unwrap_or(false);
    (bytes, complete)
}

fn skip_vorbis_codebook(bits: &mut BitReaderRtl<'_>, bytes: &mut u64) -> std::io::Result<bool> {
    if bits.read_bits_leq32(24)? != 0x56_43_42 {
        return Ok(false);
    }
    let dimensions = bits.read_bits_leq32(16)?;
    let entries = bits.read_bits_leq32(24)?;
    // The decoder refuses these before it allocates.
    if dimensions == 0 || dimensions > 32 || entries > 128 * 1024 {
        return Ok(false);
    }
    *bytes += u64::from(entries) * VORBIS_ENTRY_BYTES;

    if bits.read_bool()? {
        // Lengths in ascending order: how many entries have each one.
        bits.read_bits_leq32(5)?;
        let mut current = 0;
        loop {
            current += bits.read_bits_leq32(u32::BITS - (entries - current).leading_zeros())?;
            if current > entries {
                return Ok(false);
            }
            if current == entries {
                break;
            }
        }
    } else {
        let sparse = bits.read_bool()?;
        for _ in 0..entries {
            if !sparse || bits.read_bool()? {
                bits.read_bits_leq32(5)?;
            }
        }
    }

    let lookup = bits.read_bits_leq32(4)?;
    if lookup == 0 {
        return Ok(true);
    }
    if lookup > 2 {
        return Ok(false);
    }
    bits.read_bits_leq32(32)?;
    bits.read_bits_leq32(32)?;
    let value_bits = bits.read_bits_leq32(4)? + 1;
    bits.read_bool()?;
    let values = if lookup == 1 {
        // The largest n with n^dimensions <= entries.
        (1..=entries)
            .take_while(|n| {
                n.checked_pow(dimensions)
                    .is_some_and(|power| power <= entries)
            })
            .last()
            .unwrap_or(0)
    } else {
        entries * dimensions
    };
    for _ in 0..values {
        bits.read_bits_leq32(value_bits)?;
    }
    *bytes += u64::from(entries * dimensions) * std::mem::size_of::<f32>() as u64;
    Ok(true)
}

/// Copy any sample format out of a decoded buffer as interleaved f32.
fn append_interleaved(buf: &GenericAudioBufferRef<'_>, out: &mut Vec<f32>) {
    out.clear();
    buf.copy_to_vec_interleaved(out);
}

/// Takes decoded interleaved samples a packet at a time and writes the output WAV:
/// optional downmix to mono, resampling, then 16-bit encoding.
struct Sink<'w> {
    source_channels: usize,
    mono: bool,
    /// `None` when the source rate already is the target rate.
    resampler: Option<StreamResampler>,
    /// Samples of an incomplete frame, kept until the next packet completes it.
    carry: Vec<f32>,
    /// Scratch for one packet's worth of downmixed or converted samples.
    frames: Vec<f32>,
    scratch: Vec<f64>,
    writer: Output<'w>,
}

impl<'w> Sink<'w> {
    fn new(
        out: &'w mut Cursor<Vec<u8>>,
        source_channels: usize,
        source_rate: u32,
        cfg: &VideoAudioConfig,
        bounds: &Bounds,
    ) -> Result<Self, PluginError> {
        let out_channels = if cfg.mono { 1 } else { source_channels };
        let resampler = if source_rate == cfg.sample_rate {
            None
        } else {
            Some(StreamResampler::new(
                out_channels,
                source_rate,
                cfg.sample_rate,
                &bounds.memory,
            )?)
        };
        let spec = hound::WavSpec {
            channels: out_channels as u16,
            sample_rate: cfg.sample_rate,
            bits_per_sample: 16,
            sample_format: hound::SampleFormat::Int,
        };
        let writer = hound::WavWriter::new(out, spec)
            .map_err(|e| PluginError::non_retryable(format!("cannot start wav encoding: {e}")))?;
        Ok(Self {
            source_channels,
            mono: cfg.mono,
            resampler,
            carry: Vec::new(),
            frames: Vec::new(),
            scratch: Vec::new(),
            writer: Output {
                wav: writer,
                budget: DecodeBudget::new(bounds.decode, NAME).with_memory(bounds.memory.clone()),
            },
        })
    }

    /// Feed interleaved samples in the source layout.
    fn push(&mut self, samples: &[f32]) -> Result<(), PluginError> {
        if samples.is_empty() {
            return Ok(());
        }
        let channels = self.source_channels;
        let downmix = self.mono && channels > 1;
        if !downmix && self.resampler.is_none() {
            // Nothing to do per frame: encode the samples as they are.
            return self.writer.write(samples.iter().copied());
        }

        // Downmixing and resampling work on whole frames, and a packet need not end
        // on one, so an incomplete frame waits for the next packet.
        let mut frames = std::mem::take(&mut self.frames);
        frames.clear();
        if channels > 1 {
            self.carry.extend_from_slice(samples);
            let whole = self.carry.len() / channels * channels;
            if downmix {
                for frame in self.carry[..whole].chunks_exact(channels) {
                    let sum: f32 = frame.iter().sum();
                    frames.push(sum / channels as f32);
                }
            } else {
                frames.extend_from_slice(&self.carry[..whole]);
            }
            self.carry.drain(..whole);
        } else {
            frames.extend_from_slice(samples);
        }

        let result = match self.resampler.as_mut() {
            None => self.writer.write(frames.iter().copied()),
            Some(resampler) => {
                self.scratch.clear();
                self.scratch.extend(frames.iter().map(|&s| f64::from(s)));
                let writer = &mut self.writer;
                resampler.push(&self.scratch, &mut |out| {
                    writer.write(out.iter().map(|&v| v as f32))
                })
            }
        };
        self.frames = frames;
        result
    }

    /// Flush the resampler and finalize the WAV header.
    fn finish(mut self) -> Result<(), PluginError> {
        if let Some(resampler) = self.resampler.take() {
            let writer = &mut self.writer;
            resampler.finish(&mut |out| writer.write(out.iter().map(|&v| v as f32)))?;
        }
        self.writer
            .wav
            .finalize()
            .map_err(|e| PluginError::non_retryable(format!("cannot finalize wav: {e}")))
    }
}

/// The WAV being written, and the budget its bytes are charged to.
struct Output<'w> {
    wav: hound::WavWriter<&'w mut Cursor<Vec<u8>>>,
    budget: DecodeBudget,
}

impl Output<'_> {
    /// Encode f32 samples in [-1, 1] as 16-bit PCM, once their bytes are paid for.
    fn write(&mut self, samples: impl ExactSizeIterator<Item = f32>) -> Result<(), PluginError> {
        let bytes = (samples.len() * std::mem::size_of::<i16>()) as u64;
        self.budget.add_bytes(bytes).map_err(|e| match e {
            PluginError::InvalidInput(m) => PluginError::InvalidInput(format!(
                "{m}. For audio, a lower `sample_rate`, `mono: true` or a shorter \
                 `max_duration_secs` makes the output smaller"
            )),
            other => other,
        })?;
        for s in samples {
            let clamped = (s.clamp(-1.0, 1.0) * i16::MAX as f32).round() as i16;
            self.wav.write_sample(clamped).map_err(|e| {
                PluginError::non_retryable(format!("cannot write wav samples: {e}"))
            })?;
        }
        Ok(())
    }
}

/// Samples in one block of the FFT resampler, input and output together, over every
/// channel: rubato works on whole multiples of the two rates divided by their greatest
/// common divisor.
fn resampler_block_samples(channels: usize, from_rate: u32, to_rate: u32) -> u64 {
    let (mut gcd, mut rest) = (u64::from(from_rate), u64::from(to_rate));
    while rest != 0 {
        (gcd, rest) = (rest, gcd % rest);
    }
    let gcd = gcd.max(1);
    let (input, output) = (u64::from(from_rate) / gcd, u64::from(to_rate) / gcd);
    let blocks = (RESAMPLE_CHUNK as u64).div_ceil(input.max(1));
    blocks * (input + output) * channels as u64
}

/// Band-limited resampling with rubato's FFT resampler, fed a packet at a time.
///
/// This reproduces `Resampler::process_all_into_buffer` exactly (same chunking, the
/// same trim of the startup delay, the same final partial chunk and zero padding, the
/// same output length) without needing the whole clip in memory: input is buffered
/// only until a chunk is full, and output is handed on as soon as no later step can
/// rewrite it.
struct StreamResampler {
    resampler: Fft<f64>,
    channels: usize,
    /// Interleaved input not yet fed to the resampler.
    pending: Vec<f64>,
    /// Reused input and output chunk buffers.
    chunk_in: Vec<f64>,
    chunk_out: Vec<f64>,
    /// Total input frames received.
    frames_in: usize,
    /// Output frames from logical position `flushed` on (interleaved).
    out: Vec<f64>,
    flushed: usize,
    /// Logical write position and output length, as in `process_all_into_buffer`.
    output_offset: usize,
    output_len: usize,
    frames_to_trim: usize,
}

impl StreamResampler {
    fn new(
        channels: usize,
        from_rate: u32,
        to_rate: u32,
        memory: &MemoryLease,
    ) -> Result<Self, PluginError> {
        let block = resampler_block_samples(channels, from_rate, to_rate);
        if block > MAX_RESAMPLER_SAMPLES {
            return Err(PluginError::non_retryable(format!(
                "cannot resample {channels} channels from {from_rate} Hz to {to_rate} Hz: it \
                 takes blocks of {block} samples, over the {MAX_RESAMPLER_SAMPLES} allowed. \
                 Set `mono: true`, or re-encode the file at a standard rate such as 48000 Hz"
            )));
        }
        memory.grow_blocking(block * RESAMPLER_BYTES_PER_SAMPLE)?;
        let resampler = Fft::<f64>::new(
            from_rate as usize,
            to_rate as usize,
            RESAMPLE_CHUNK,
            channels,
            FixedSync::Both,
        )
        .map_err(|e| {
            PluginError::non_retryable(format!(
                "cannot resample {from_rate} Hz to {to_rate} Hz: {e}"
            ))
        })?;
        let frames_to_trim = resampler.output_delay();
        let chunk_in = vec![0.0; resampler.input_frames_max() * channels];
        let chunk_out = vec![0.0; resampler.output_frames_max() * channels];
        Ok(Self {
            resampler,
            channels,
            pending: Vec::new(),
            chunk_in,
            chunk_out,
            frames_in: 0,
            out: Vec::new(),
            flushed: 0,
            output_offset: 0,
            output_len: 0,
            frames_to_trim,
        })
    }

    /// Feed whole interleaved frames; `emit` receives finished output frames.
    fn push(
        &mut self,
        frames: &[f64],
        emit: &mut dyn FnMut(&[f64]) -> Result<(), PluginError>,
    ) -> Result<(), PluginError> {
        self.pending.extend_from_slice(frames);
        self.frames_in += frames.len() / self.channels;
        // Like `process_all_into_buffer`, process full chunks while more than one
        // chunk is left: the last one (even if full) is handled as the partial chunk.
        while self.pending.len() / self.channels > self.resampler.input_frames_next() {
            let consumed = self.process(None)?;
            self.pending.drain(..consumed * self.channels);
            self.trim();
            if self.frames_to_trim == 0 {
                // Everything before the write position is final.
                let done = (self.output_offset - self.flushed) * self.channels;
                emit(&self.out[..done])?;
                self.out.drain(..done);
                self.flushed = self.output_offset;
            }
        }
        Ok(())
    }

    /// Process the last partial chunk, pad with silence to the expected length and
    /// emit the rest of the output.
    fn finish(
        mut self,
        emit: &mut dyn FnMut(&[f64]) -> Result<(), PluginError>,
    ) -> Result<(), PluginError> {
        let expected = (self.resampler.resample_ratio() * self.frames_in as f64).ceil() as usize;
        let left = self.pending.len() / self.channels;
        if left > 0 {
            self.process(Some(left))?;
            self.trim();
        }
        // A delay still to trim comes on top of the expected length: a clip shorter
        // than one chunk gets its delay trimmed here, while pumping silence.
        while self.output_len < expected + self.frames_to_trim {
            self.process(Some(0))?;
            self.trim();
        }
        if expected < self.flushed {
            return Err(PluginError::non_retryable(
                "resampling failed: emitted more output than the clip length",
            ));
        }
        emit(&self.out[..(expected - self.flushed) * self.channels])
    }

    /// Drop the resampler's startup delay once more than that much output exists:
    /// `process_all_into_buffer` (rubato 5.0.1+) moves every frame produced so far
    /// back by the delay. Nothing has been emitted before the trim, so that is the
    /// first `frames_to_trim` frames of `out`.
    fn trim(&mut self) {
        let t = self.frames_to_trim;
        if t == 0 || self.output_len <= t {
            return;
        }
        debug_assert_eq!(self.flushed, 0, "output is only emitted after the trim");
        self.out.drain(..t * self.channels);
        self.output_len -= t;
        self.output_offset -= t;
        self.frames_to_trim = 0;
    }

    /// Run one chunk and write its output at the current write position. Returns the
    /// number of input frames consumed.
    fn process(&mut self, partial_len: Option<usize>) -> Result<usize, PluginError> {
        let ch = self.channels;
        let available = (self.pending.len() / ch).min(self.chunk_in.len() / ch);
        let n = partial_len.unwrap_or(available).min(available);
        self.chunk_in[..n * ch].copy_from_slice(&self.pending[..n * ch]);

        let in_frames = self.chunk_in.len() / ch;
        let out_frames = self.chunk_out.len() / ch;
        let input = InterleavedOwned::new_from(std::mem::take(&mut self.chunk_in), ch, in_frames)
            .map_err(|e| {
            PluginError::non_retryable(format!("cannot wrap decoded audio: {e}"))
        })?;
        let mut output =
            InterleavedOwned::new_from(std::mem::take(&mut self.chunk_out), ch, out_frames)
                .map_err(|e| {
                    PluginError::non_retryable(format!("cannot wrap resampled audio: {e}"))
                })?;
        let indexing = Indexing {
            input_offset: 0,
            output_offset: 0,
            active_channels_mask: None,
            partial_len,
        };
        let result = self
            .resampler
            .process_into_buffer(&input, &mut output, Some(&indexing));
        self.chunk_in = input.take_data();
        self.chunk_out = output.take_data();
        let (consumed, produced) =
            result.map_err(|e| PluginError::non_retryable(format!("resampling failed: {e}")))?;

        let at = (self.output_offset - self.flushed) * ch;
        let end = at + produced * ch;
        if self.out.len() < end {
            self.out.resize(end, 0.0);
        }
        self.out[at..end].copy_from_slice(&self.chunk_out[..produced * ch]);
        self.output_offset += produced;
        self.output_len += produced;
        Ok(consumed)
    }
}

/// Filename without its extension, folders kept, sanitized for use in an id.
fn file_stem(filename: Option<&str>) -> String {
    meili_ingest_plugin_sdk::filename_id_stem(filename)
        .unwrap_or_else(|| meili_ingest_plugin_sdk::sanitize_id("audio"))
}

/// Lower-case file extension, used as a probe hint.
fn extension(filename: Option<&str>) -> Option<String> {
    filename
        .and_then(|f| f.rsplit_once('.'))
        .map(|(_, ext)| ext.to_ascii_lowercase())
        .filter(|e| !e.is_empty())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Synthesise a WAV so the tests need no checked-in binaries. Symphonia decodes
    /// WAV/PCM, so this exercises the whole demux → decode → downmix → resample →
    /// encode path.
    fn wav(freq: f64, secs: f64, rate: u32, channels: u16) -> Vec<u8> {
        let spec = hound::WavSpec {
            channels,
            sample_rate: rate,
            bits_per_sample: 16,
            sample_format: hound::SampleFormat::Int,
        };
        let mut cursor = Cursor::new(Vec::new());
        {
            let mut w = hound::WavWriter::new(&mut cursor, spec).expect("writer");
            let frames = (rate as f64 * secs) as usize;
            for i in 0..frames {
                let t = i as f64 / rate as f64;
                let v =
                    (0.6 * (2.0 * std::f64::consts::PI * freq * t).sin() * i16::MAX as f64) as i16;
                for _ in 0..channels {
                    w.write_sample(v).expect("sample");
                }
            }
            w.finalize().expect("finalize");
        }
        cursor.into_inner()
    }

    fn read_wav(bytes: &[u8]) -> (hound::WavSpec, Vec<f32>) {
        let reader = hound::WavReader::new(Cursor::new(bytes)).expect("readable wav");
        let spec = reader.spec();
        let samples: Vec<f32> = reader
            .into_samples::<i16>()
            .map(|s| s.expect("sample") as f32 / i16::MAX as f32)
            .collect();
        (spec, samples)
    }

    /// Dominant frequency of a mono signal, by Goertzel over candidate bins.
    fn dominant_freq(samples: &[f32], rate: u32) -> f64 {
        let mut best = (0.0f64, 0.0f64);
        let mut f = 100.0f64;
        while f < (rate as f64 / 2.0) - 50.0 {
            let w = 2.0 * std::f64::consts::PI * f / rate as f64;
            let coeff = 2.0 * w.cos();
            let (mut s1, mut s2) = (0.0f64, 0.0f64);
            for &x in samples {
                let s0 = f64::from(x) + coeff * s1 - s2;
                s2 = s1;
                s1 = s0;
            }
            let power = s1 * s1 + s2 * s2 - coeff * s1 * s2;
            if power > best.1 {
                best = (f, power);
            }
            f += 5.0;
        }
        best.0
    }

    async fn run(bytes: Vec<u8>, mime: &str, name: &str, cfg: serde_json::Value) -> PluginOutput {
        VideoAudioExtractorPlugin::new()
            .execute(
                &ActivityContext::noop(),
                PluginInput::Bytes(Blob::new(bytes, mime, Some(name.to_string()))),
                cfg,
            )
            .await
            .expect("extraction succeeds")
    }

    #[tokio::test]
    async fn stereo_44100_becomes_mono_16000_preserving_the_tone() {
        let out = run(
            wav(440.0, 0.5, 44_100, 2),
            "audio/wav",
            "clip.wav",
            serde_json::json!({}),
        )
        .await;
        let bytes = match out {
            PluginOutput::Bytes(b) => {
                assert_eq!(b.mime, "audio/wav");
                assert_eq!(b.filename.as_deref(), Some("clip.wav"));
                b.data
            }
            other => panic!("expected bytes, got {other:?}"),
        };
        let (spec, samples) = read_wav(&bytes);
        assert_eq!(spec.channels, 1);
        assert_eq!(spec.sample_rate, 16_000);
        assert_eq!(spec.bits_per_sample, 16);

        // Duration survives the rate change (allow a few ms of resampler edge effects).
        let secs = samples.len() as f64 / 16_000.0;
        assert!((secs - 0.5).abs() < 0.02, "duration drifted: {secs}s");

        // And so does the signal: still a 440 Hz tone, not aliased noise.
        let peak = dominant_freq(&samples, 16_000);
        assert!(
            (peak - 440.0).abs() <= 10.0,
            "dominant frequency was {peak} Hz"
        );
    }

    #[tokio::test]
    async fn a_tone_above_the_new_nyquist_is_filtered_not_aliased() {
        // 15 kHz at 44.1 kHz cannot exist at 16 kHz (Nyquist 8 kHz). A naive
        // decimator would fold it down to ~1 kHz; a band-limited resampler must not.
        let out = run(
            wav(15_000.0, 0.4, 44_100, 1),
            "audio/wav",
            "hf.wav",
            serde_json::json!({}),
        )
        .await;
        let bytes = match out {
            PluginOutput::Bytes(b) => b.data,
            other => panic!("expected bytes, got {other:?}"),
        };
        let (_, samples) = read_wav(&bytes);
        let energy: f64 = samples
            .iter()
            .map(|s| f64::from(*s) * f64::from(*s))
            .sum::<f64>()
            / samples.len().max(1) as f64;
        assert!(
            energy < 0.01,
            "out-of-band tone leaked through with energy {energy}"
        );
    }

    #[tokio::test]
    async fn already_16k_mono_passes_through_untouched() {
        let source = wav(440.0, 0.25, 16_000, 1);
        let out = run(
            source.clone(),
            "audio/wav",
            "same.wav",
            serde_json::json!({}),
        )
        .await;
        let bytes = match out {
            PluginOutput::Bytes(b) => b.data,
            other => panic!("expected bytes, got {other:?}"),
        };
        let (spec, samples) = read_wav(&bytes);
        let (_, original) = read_wav(&source);
        assert_eq!(spec.sample_rate, 16_000);
        assert_eq!(spec.channels, 1);
        assert_eq!(samples.len(), original.len());
        for (a, b) in samples.iter().zip(original.iter()) {
            assert!(
                (a - b).abs() < 1e-3,
                "resampling altered a pass-through file"
            );
        }
    }

    #[tokio::test]
    async fn sample_rate_and_mono_are_configurable() {
        let out = run(
            wav(300.0, 0.3, 44_100, 2),
            "audio/wav",
            "cfg.wav",
            serde_json::json!({"sample_rate": 8000, "mono": false}),
        )
        .await;
        let bytes = match out {
            PluginOutput::Bytes(b) => b.data,
            other => panic!("expected bytes, got {other:?}"),
        };
        let (spec, _) = read_wav(&bytes);
        assert_eq!(spec.sample_rate, 8_000);
        assert_eq!(spec.channels, 2);
    }

    #[tokio::test]
    async fn max_duration_truncates() {
        let out = run(
            wav(440.0, 2.0, 44_100, 1),
            "audio/wav",
            "long.wav",
            serde_json::json!({"max_duration_secs": 1}),
        )
        .await;
        let bytes = match out {
            PluginOutput::Bytes(b) => b.data,
            other => panic!("expected bytes, got {other:?}"),
        };
        let (_, samples) = read_wav(&bytes);
        let secs = samples.len() as f64 / 16_000.0;
        assert!(secs <= 1.05, "expected about 1s, got {secs}s");
        assert!(secs > 0.9, "truncated too aggressively: {secs}s");
    }

    /// `secs` seconds of silence as 1 kHz mono 16-bit WAV, written directly so a
    /// four-hour clip stays cheap to build (29 MB). At 1 kHz with `sample_rate: 1000`
    /// the extractor passes the samples through without resampling.
    fn long_silence_wav(secs: u64) -> Vec<u8> {
        let data_len = (secs * 1_000 * 2) as u32;
        let mut out = Vec::with_capacity(44 + data_len as usize);
        out.extend_from_slice(b"RIFF");
        out.extend_from_slice(&(36 + data_len).to_le_bytes());
        out.extend_from_slice(b"WAVEfmt ");
        out.extend_from_slice(&16u32.to_le_bytes());
        out.extend_from_slice(&1u16.to_le_bytes()); // PCM
        out.extend_from_slice(&1u16.to_le_bytes()); // mono
        out.extend_from_slice(&1_000u32.to_le_bytes());
        out.extend_from_slice(&2_000u32.to_le_bytes());
        out.extend_from_slice(&2u16.to_le_bytes());
        out.extend_from_slice(&16u16.to_le_bytes());
        out.extend_from_slice(b"data");
        out.extend_from_slice(&data_len.to_le_bytes());
        out.resize(44 + data_len as usize, 0);
        out
    }

    #[tokio::test]
    async fn audio_longer_than_the_default_ceiling_fails_instead_of_buffering() {
        let source = long_silence_wav(DEFAULT_MAX_DURATION_SECS + 1);
        let plugin = VideoAudioExtractorPlugin::new();
        // Unset and an explicit null both mean the default ceiling, not unlimited.
        for cfg in [
            serde_json::json!({"sample_rate": 1_000}),
            serde_json::json!({"sample_rate": 1_000, "max_duration_secs": null}),
        ] {
            let err = plugin
                .execute(
                    &ActivityContext::noop(),
                    PluginInput::Bytes(Blob::new(
                        source.clone(),
                        "audio/wav",
                        Some("long.wav".into()),
                    )),
                    cfg.clone(),
                )
                .await
                .expect_err("over the default ceiling");
            let PluginError::NonRetryable(msg) = &err else {
                panic!("expected NonRetryable for {cfg}, got {err:?}");
            };
            assert!(msg.contains("max_duration_secs"), "{msg}");
            assert!(msg.contains("14400"), "{msg}");
        }

        // An explicit larger value is honoured: the whole clip comes out.
        let out = run(
            source,
            "audio/wav",
            "long.wav",
            serde_json::json!({"sample_rate": 1_000, "max_duration_secs": DEFAULT_MAX_DURATION_SECS + 10}),
        )
        .await;
        let PluginOutput::Bytes(blob) = out else {
            panic!("expected bytes");
        };
        let frames = (blob.data.len() - 44) / 2;
        assert_eq!(frames as u64, (DEFAULT_MAX_DURATION_SECS + 1) * 1_000);
    }

    #[test]
    fn the_ceiling_rejects_only_audio_past_it() {
        let cancelled = Arc::new(AtomicBool::new(false));
        let cfg = VideoAudioConfig::default();
        let input = wav_frames(2 * 44_100 + 1, 44_100, 2);
        let err = extract(
            input,
            "audio/wav",
            Some("wav"),
            &cfg,
            DurationLimit::Reject(2),
            &Bounds::default(),
            &cancelled,
        )
        .expect_err("one frame past the ceiling");
        assert!(matches!(err, PluginError::NonRetryable(_)), "{err:?}");
        // Exactly at the ceiling is fine, and the output is not truncated.
        let input = wav_frames(2 * 44_100, 44_100, 2);
        let expected = reference::extract(input.clone(), &cfg);
        let got = extract(
            input,
            "audio/wav",
            Some("wav"),
            &cfg,
            DurationLimit::Reject(2),
            &Bounds::default(),
            &cancelled,
        )
        .expect("at the ceiling");
        assert!(got.wav == expected);
    }

    #[test]
    fn unset_means_the_default_ceiling_and_a_value_truncates() {
        assert_eq!(
            VideoAudioConfig::parse(serde_json::Value::Null)
                .expect("config")
                .duration_limit(),
            DurationLimit::Reject(DEFAULT_MAX_DURATION_SECS)
        );
        assert_eq!(
            VideoAudioConfig::parse(serde_json::json!({"max_duration_secs": null}))
                .expect("config")
                .duration_limit(),
            DurationLimit::Reject(DEFAULT_MAX_DURATION_SECS)
        );
        assert_eq!(
            VideoAudioConfig::parse(serde_json::json!({"max_duration_secs": 30}))
                .expect("config")
                .duration_limit(),
            DurationLimit::Truncate(30)
        );
        assert_eq!(DEFAULT_MAX_DURATION_SECS, 4 * 3_600);
    }

    #[tokio::test]
    async fn decoding_records_no_usage() {
        // The transcription step downstream reports the seconds it was billed for;
        // reporting them here too would count every video's audio twice.
        let ctx = ActivityContext::noop();
        VideoAudioExtractorPlugin::new()
            .execute(
                &ctx,
                PluginInput::Bytes(Blob::new(
                    wav(440.0, 0.75, 44_100, 2),
                    "audio/wav",
                    Some("meeting.wav".into()),
                )),
                serde_json::json!({}),
            )
            .await
            .expect("extraction succeeds");

        let usage = ctx.usage();
        assert!(usage.is_empty(), "recorded {usage:?}");
        assert_eq!(usage.audio_seconds, 0.0);
    }

    #[tokio::test]
    async fn undecodable_bytes_name_the_supported_formats() {
        let err = VideoAudioExtractorPlugin::new()
            .execute(
                &ActivityContext::noop(),
                PluginInput::Bytes(Blob::new(
                    vec![0x00, 0x01, 0x02, 0x03, 0xff, 0xfe],
                    "video/mp4",
                    Some("broken.mp4".into()),
                )),
                serde_json::json!({}),
            )
            .await
            .expect_err("garbage must be rejected");
        match err {
            PluginError::NonRetryable(m) => {
                assert!(m.contains("AAC-LC"), "message should list codecs: {m}")
            }
            other => panic!("unexpected error: {other:?}"),
        }
    }

    #[tokio::test]
    async fn rejects_non_media_and_wrong_input_kinds() {
        let plugin = VideoAudioExtractorPlugin::new();
        let err = plugin
            .execute(
                &ActivityContext::noop(),
                PluginInput::Bytes(Blob::new(b"%PDF-1.4".to_vec(), "application/pdf", None)),
                serde_json::json!({}),
            )
            .await
            .expect_err("pdf must be rejected");
        assert!(matches!(err, PluginError::InvalidInput(_)));

        let err = plugin
            .execute(
                &ActivityContext::noop(),
                PluginInput::Documents(vec![]),
                serde_json::json!({}),
            )
            .await
            .expect_err("documents must be rejected");
        assert!(matches!(err, PluginError::InvalidInput(_)));
    }

    #[tokio::test]
    async fn cancellation_is_observed() {
        let ctx = ActivityContext::noop();
        ctx.cancellation_flag().store(true, Ordering::Relaxed);
        let err = VideoAudioExtractorPlugin::new()
            .execute(
                &ctx,
                PluginInput::Bytes(Blob::new(
                    wav(440.0, 0.2, 44_100, 1),
                    "audio/wav",
                    Some("c.wav".into()),
                )),
                serde_json::json!({}),
            )
            .await
            .expect_err("cancelled");
        assert!(matches!(err, PluginError::Cancelled));
    }

    #[tokio::test]
    async fn invalid_config_is_rejected() {
        let plugin = VideoAudioExtractorPlugin::new();
        for cfg in [
            serde_json::json!({"sample_rate": 10}),
            serde_json::json!({"max_duration_secs": 0}),
            serde_json::json!({"nope": true}),
        ] {
            let err = plugin
                .execute(
                    &ActivityContext::noop(),
                    PluginInput::Bytes(Blob::new(wav(440.0, 0.05, 16_000, 1), "audio/wav", None)),
                    cfg.clone(),
                )
                .await
                .expect_err("config must be rejected");
            assert!(matches!(err, PluginError::InvalidConfig(_)), "config {cfg}");
        }
    }

    #[test]
    fn manifest_is_well_formed() {
        let m = VideoAudioExtractorPlugin::new().manifest();
        assert_eq!(m.name, NAME);
        assert_eq!(m.accepts, vec![InputKind::Bytes]);
        assert_eq!(m.produces, OutputKind::Bytes);
        let props = m.config_schema["properties"]
            .as_object()
            .expect("properties");
        for key in ["sample_rate", "mono", "max_duration_secs", "track"] {
            assert!(props.contains_key(key), "schema missing {key}");
        }
        assert_eq!(
            m.config_schema["additionalProperties"],
            serde_json::json!(false)
        );
    }

    /// The whole-clip pipeline this plugin used before it streamed: decode every
    /// packet into one buffer, truncate, downmix, resample with
    /// `process_all_into_buffer`, encode. The streaming pass must produce the same
    /// bytes.
    mod reference {
        use super::super::*;

        pub fn decode(data: Vec<u8>, cfg: &VideoAudioConfig) -> (Vec<f32>, usize, u32) {
            let mss = MediaSourceStream::new(Box::new(Cursor::new(data)), Default::default());
            let mut hint = Hint::new();
            hint.mime_type("audio/wav");
            let mut format = symphonia::default::get_probe()
                .probe(
                    &hint,
                    mss,
                    FormatOptions::default(),
                    MetadataOptions::default(),
                )
                .expect("probe");
            let track = format.default_track(TrackType::Audio).expect("track");
            let track_id = track.id;
            let Some(CodecParameters::Audio(params)) = track.codec_params.clone() else {
                panic!("no audio params");
            };
            let mut decoder = symphonia::default::get_codecs()
                .make_audio_decoder(&params, &AudioDecoderOptions::default())
                .expect("decoder");
            let mut samples = Vec::new();
            let mut interleaved = Vec::new();
            let (mut channels, mut rate) = (0usize, 0u32);
            let max_frames = cfg
                .max_duration_secs
                .map(|s| s.saturating_mul(u64::from(params.sample_rate.unwrap_or(48_000))));
            while let Ok(Some(packet)) = format.next_packet() {
                if packet.track_id != track_id {
                    continue;
                }
                let buf = decoder.decode(&packet).expect("decode");
                append_interleaved(&buf, &mut interleaved);
                if channels == 0 {
                    channels = buf.spec().channels().count();
                    rate = buf.spec().rate();
                }
                samples.append(&mut interleaved);
                if let Some(max) = max_frames
                    && (samples.len() / channels) as u64 >= max
                {
                    break;
                }
            }
            if let Some(max) = cfg.max_duration_secs {
                let keep = (max.saturating_mul(u64::from(rate)) as usize).saturating_mul(channels);
                samples.truncate(keep.min(samples.len()));
            }
            (samples, channels, rate)
        }

        fn downmix_to_mono(samples: &[f32], channels: usize) -> Vec<f32> {
            if channels <= 1 {
                return samples.to_vec();
            }
            let frames = samples.len() / channels;
            let mut mono = Vec::with_capacity(frames);
            for frame in 0..frames {
                let start = frame * channels;
                let sum: f32 = samples[start..start + channels].iter().sum();
                mono.push(sum / channels as f32);
            }
            mono
        }

        fn resample(samples: Vec<f32>, channels: usize, from: u32, to: u32) -> Vec<f32> {
            if from == to || samples.is_empty() {
                return samples;
            }
            let frames = samples.len() / channels.max(1);
            let data: Vec<f64> = samples.into_iter().map(f64::from).collect();
            let input = InterleavedOwned::new_from(data, channels, frames).expect("wrap");
            let mut resampler = Fft::<f64>::new(
                from as usize,
                to as usize,
                RESAMPLE_CHUNK,
                channels,
                FixedSync::Both,
            )
            .expect("resampler");
            let needed = resampler.process_all_needed_output_len(frames);
            let mut output = InterleavedOwned::<f64>::new(0.0, channels, needed);
            let (_, produced) = resampler
                .process_all_into_buffer(&input, &mut output, frames, None)
                .expect("resample");
            let mut data = output.take_data();
            data.truncate(produced * channels);
            data.into_iter().map(|v| v as f32).collect()
        }

        fn encode(samples: &[f32], channels: u16, rate: u32) -> Vec<u8> {
            let spec = hound::WavSpec {
                channels,
                sample_rate: rate,
                bits_per_sample: 16,
                sample_format: hound::SampleFormat::Int,
            };
            let mut cursor = Cursor::new(Vec::new());
            {
                let mut w = hound::WavWriter::new(&mut cursor, spec).expect("writer");
                for &s in samples {
                    let v = (s.clamp(-1.0, 1.0) * i16::MAX as f32).round() as i16;
                    w.write_sample(v).expect("sample");
                }
                w.finalize().expect("finalize");
            }
            cursor.into_inner()
        }

        pub fn extract(data: Vec<u8>, cfg: &VideoAudioConfig) -> Vec<u8> {
            let (samples, channels, rate) = decode(data, cfg);
            let target_channels = if cfg.mono { 1 } else { channels };
            let mixed = if cfg.mono {
                downmix_to_mono(&samples, channels)
            } else {
                samples
            };
            let out = resample(mixed, target_channels, rate, cfg.sample_rate);
            encode(&out, target_channels as u16, cfg.sample_rate)
        }
    }

    /// A WAV of exactly `frames` frames; each channel carries a different tone.
    fn wav_frames(frames: usize, rate: u32, channels: u16) -> Vec<u8> {
        let spec = hound::WavSpec {
            channels,
            sample_rate: rate,
            bits_per_sample: 16,
            sample_format: hound::SampleFormat::Int,
        };
        let mut cursor = Cursor::new(Vec::new());
        {
            let mut w = hound::WavWriter::new(&mut cursor, spec).expect("writer");
            for i in 0..frames {
                let t = i as f64 / f64::from(rate);
                for c in 0..channels {
                    let f = 300.0 + 170.0 * f64::from(c) + 40.0 * t;
                    let v = 0.7 * (2.0 * std::f64::consts::PI * f * t).sin();
                    w.write_sample((v * 32767.0) as i16).expect("sample");
                }
            }
            w.finalize().expect("finalize");
        }
        cursor.into_inner()
    }

    fn streamed(data: Vec<u8>, cfg: &VideoAudioConfig) -> Vec<u8> {
        extract(
            data,
            "audio/wav",
            Some("wav"),
            cfg,
            cfg.duration_limit(),
            &Bounds::default(),
            &Arc::new(AtomicBool::new(false)),
        )
        .expect("extraction succeeds")
        .wav
    }

    /// A small WAV whose header claims `rate` and `channels`, whatever the data is.
    fn forged_wav(rate: u32, channels: u16, frames: usize) -> Vec<u8> {
        let data_len = frames * usize::from(channels);
        let mut out = Vec::new();
        out.extend_from_slice(b"RIFF");
        out.extend_from_slice(&(36 + data_len as u32).to_le_bytes());
        out.extend_from_slice(b"WAVEfmt ");
        out.extend_from_slice(&16u32.to_le_bytes());
        out.extend_from_slice(&1u16.to_le_bytes()); // PCM
        out.extend_from_slice(&channels.to_le_bytes());
        out.extend_from_slice(&rate.to_le_bytes());
        out.extend_from_slice(&rate.wrapping_mul(u32::from(channels)).to_le_bytes());
        out.extend_from_slice(&channels.to_le_bytes()); // block align, 8-bit samples
        out.extend_from_slice(&8u16.to_le_bytes());
        out.extend_from_slice(b"data");
        out.extend_from_slice(&(data_len as u32).to_le_bytes());
        out.resize(44 + data_len, 128);
        out
    }

    fn try_extract(
        data: Vec<u8>,
        cfg: serde_json::Value,
        bounds: &Bounds,
    ) -> Result<Extracted, PluginError> {
        let cfg = VideoAudioConfig::parse(cfg).expect("config");
        extract(
            data,
            "audio/wav",
            Some("wav"),
            &cfg,
            cfg.duration_limit(),
            bounds,
            &Arc::new(AtomicBool::new(false)),
        )
    }

    /// The resampler's block can span a second of source audio, so a 4 KB file with a
    /// forged rate used to take gigabytes.
    #[test]
    fn a_forged_sample_rate_is_refused_before_the_resampler_is_sized() {
        for rate in [999, 768_001, 20_000_003, u32::MAX] {
            let err = try_extract(
                forged_wav(rate, 1, 4_000),
                serde_json::json!({}),
                &Bounds::default(),
            )
            .expect_err("forged rate");
            assert!(
                matches!(&err, PluginError::NonRetryable(m) if m.contains("sample rate of")),
                "{rate}: {err:?}"
            );
        }
        for rate in [1_000, 11_025, 22_254, 192_000, 767_999, 768_000] {
            try_extract(
                forged_wav(rate, 1, 4_000),
                serde_json::json!({}),
                &Bounds::default(),
            )
            .unwrap_or_else(|e| panic!("{rate} Hz is a usable rate: {e}"));
        }
    }

    /// The WAV reader refuses such a file itself; an MP4 or CAF track gets here.
    #[test]
    fn a_forged_channel_count_is_refused() {
        let declared = |channels| {
            let mut params = AudioCodecParameters::new();
            params.with_channels(symphonia::core::audio::Channels::Discrete(channels));
            check_codec_params(&mut params, &AtomicBool::new(false))
        };
        let err = declared(65_000).expect_err("65,000 channels");
        assert!(
            matches!(&err, PluginError::NonRetryable(m) if m.contains("65000 audio channels")),
            "{err:?}"
        );
        declared(64).expect("the widest real layout");
        // What the decoder reports is held to the same limit.
        assert!(check_source(48_000, MAX_CHANNELS + 1).is_err());
    }

    /// Within the accepted rates, many channels at a rate sharing no factor with the
    /// output rate still multiply the block.
    #[test]
    fn a_resampler_block_past_the_ceiling_is_refused() {
        // What rubato really allocates per block is what the ceiling is checked on.
        for (from, to) in [(44_100, 16_000), (48_000, 44_100), (22_254, 16_000)] {
            let fft = Fft::<f64>::new(
                from as usize,
                to as usize,
                RESAMPLE_CHUNK,
                2,
                FixedSync::Both,
            )
            .expect("resampler");
            let real = 2 * (fft.input_frames_max() + fft.output_frames_max());
            assert_eq!(resampler_block_samples(2, from, to), real as u64);
        }

        let unlimited = MemoryLease::unlimited();
        assert!(matches!(
            StreamResampler::new(64, 767_999, 16_000, &unlimited).err(),
            Some(PluginError::NonRetryable(m)) if m.contains("blocks of")
        ));
        for (channels, from) in [(64, 48_000), (64, 44_100), (8, 192_001), (2, 767_999)] {
            StreamResampler::new(channels, from, 16_000, &unlimited)
                .unwrap_or_else(|e| panic!("{channels} channels at {from} Hz: {e}"));
        }
    }

    /// A tenant's `sample_rate` multiplied a small upload into gigabytes of WAV.
    #[test]
    fn the_output_is_bounded_by_the_worker_s_decode_limit() {
        let limit = |max_decoded_bytes| Bounds {
            decode: DecodeLimits {
                max_decoded_bytes,
                ..Default::default()
            },
            ..Default::default()
        };
        // 4 s at 1 kHz become 4 s at 384 kHz: 3 MB out of 4 KB.
        let cfg = serde_json::json!({"sample_rate": 384_000});
        let err = try_extract(forged_wav(1_000, 1, 4_000), cfg.clone(), &limit(1_000_000))
            .expect_err("3 MB of output");
        assert!(
            matches!(&err, PluginError::InvalidInput(m)
                if m.contains("PARSER_MAX_DECODED_MB") && m.contains("sample_rate")),
            "{err:?}"
        );
        let out = try_extract(forged_wav(1_000, 1, 4_000), cfg, &limit(4 * 384_000 * 2))
            .expect("exactly at the limit");
        assert_eq!(out.wav.len(), 44 + 4 * 384_000 * 2);
        // The pass-through path counts too.
        assert!(
            try_extract(
                forged_wav(16_000, 1, 4_000),
                serde_json::json!({}),
                &limit(7_999)
            )
            .is_err()
        );
    }

    #[test]
    fn the_output_is_drawn_from_the_worker_s_memory() {
        let pool = meili_ingest_plugin_sdk::MemoryPool::with_wait(
            64 << 20,
            std::time::Duration::from_millis(5),
        );
        let bounds = Bounds {
            memory: pool.lease(Arc::default()),
            ..Default::default()
        };
        let run = || {
            try_extract(
                forged_wav(1_000, 1, 4_000),
                serde_json::json!({"sample_rate": 384_000}),
                &bounds,
            )
        };
        let out = run().expect("room in the pool");
        assert!(
            pool.used() >= out.wav.len() as u64,
            "{} leased",
            pool.used()
        );
        bounds.memory.shrink(u64::MAX);
        let neighbour = pool.lease(Arc::default());
        neighbour.grow_blocking(63 << 20).expect("empty pool");
        let err = run().expect_err("the pool is full");
        assert!(err.is_retryable(), "{err:?}");
    }

    /// A QuickTime LPCM track declares its frames per packet as a u32, and the PCM
    /// decoder allocates that many per channel up front.
    #[test]
    fn declared_codec_parameters_do_not_size_buffers() {
        let mut params = AudioCodecParameters::new();
        params.with_max_frames_per_packet(u64::from(u32::MAX));
        check_codec_params(&mut params, &AtomicBool::new(false)).expect("only a hint");
        assert_eq!(params.max_frames_per_packet, Some(MAX_FRAMES_HINT));
    }

    /// Bits in the order Vorbis packs them: least significant first.
    #[derive(Default)]
    struct BitWriter {
        bytes: Vec<u8>,
        used: usize,
    }

    impl BitWriter {
        fn put(&mut self, value: u32, width: u32) {
            for i in 0..width {
                if self.used.is_multiple_of(8) {
                    self.bytes.push(0);
                }
                let bit = ((value >> i) & 1) as u8;
                *self.bytes.last_mut().expect("a byte") |= bit << (self.used % 8);
                self.used += 1;
            }
        }
    }

    /// Identification and setup headers with `count` codebooks of 2^`entries_exp`
    /// entries, all of the same length, and a type 1 lookup of `dimensions`.
    fn vorbis_headers(count: u32, entries_exp: u32, dimensions: u32) -> Vec<u8> {
        let entries = 1u32 << entries_exp;
        let mut out = b"\x01vorbis".to_vec();
        out.extend_from_slice(&0u32.to_le_bytes());
        out.push(1);
        out.extend_from_slice(&44_100u32.to_le_bytes());
        out.extend_from_slice(&[0; 12]);
        out.extend_from_slice(&[0xb8, 1]);
        out.extend_from_slice(b"\x05vorbis");
        let mut bits = BitWriter::default();
        bits.put(count - 1, 8);
        for _ in 0..count {
            bits.put(0x56_43_42, 24);
            bits.put(dimensions, 16);
            bits.put(entries, 24);
            bits.put(1, 1); // ordered
            bits.put(entries_exp - 1, 5);
            bits.put(entries, entries_exp + 1);
            bits.put(1, 4); // lookup type 1
            bits.put(0, 32);
            bits.put(0, 32);
            bits.put(0, 4);
            bits.put(0, 1);
            let values = (1..=entries)
                .take_while(|n| n.checked_pow(dimensions).is_some_and(|p| p <= entries))
                .count();
            bits.put(0, values as u32);
        }
        out.extend(bits.bytes);
        out
    }

    fn vorbis_params(headers: Vec<u8>) -> AudioCodecParameters {
        let mut params = AudioCodecParameters::new();
        params
            .for_codec(CODEC_ID_VORBIS)
            .with_extra_data(headers.into_boxed_slice());
        params
    }

    /// Each of these signatures starts a parse that reads 131,072 entries from what
    /// follows: 28 seconds for a megabyte when every one had a limit of its own.
    #[test]
    fn repeated_vorbis_setup_signatures_share_one_limit() {
        let unit = b"\x05vorbis\x00BCV\x01\x00\x00\x00\x02\x02";
        let mut params = vorbis_params(unit.repeat(MAX_CODEC_DATA_BYTES / unit.len()));
        let started = std::time::Instant::now();
        let err = check_codec_params(&mut params, &AtomicBool::new(false))
            .expect_err("thousands of codebooks");
        assert!(
            matches!(&err, PluginError::NonRetryable(m) if m.contains("codebooks")),
            "{err:?}"
        );
        assert!(started.elapsed().as_secs() < 5, "{:?}", started.elapsed());
    }

    #[test]
    fn oversized_codec_data_is_refused_and_cancellation_is_seen() {
        let running = AtomicBool::new(false);
        let mut params = AudioCodecParameters::new();
        params.with_extra_data(vec![0; MAX_CODEC_DATA_BYTES].into_boxed_slice());
        check_codec_params(&mut params, &running).expect("at the limit");
        params.with_extra_data(vec![0; MAX_CODEC_DATA_BYTES + 1].into_boxed_slice());
        let err = check_codec_params(&mut params, &running).expect_err("a giant header");
        assert!(
            matches!(&err, PluginError::NonRetryable(m) if m.contains("codec data")),
            "{err:?}"
        );
        let err = check_codec_params(
            &mut vorbis_params(vorbis_headers(2, 13, 8)),
            &AtomicBool::new(true),
        )
        .expect_err("cancelled");
        assert!(matches!(err, PluginError::Cancelled), "{err:?}");
    }

    /// The decoder caps one codebook at 16 MiB but reads up to 256 of them, each
    /// costing some 30 bytes of header.
    #[test]
    fn a_vorbis_header_declaring_gigabytes_of_codebooks_is_refused() {
        let params = vorbis_params;
        let check = |params: &mut _| check_codec_params(params, &AtomicBool::new(false));
        let hostile = vorbis_headers(256, 17, 32);
        assert!(hostile.len() < 16 * 1024, "{} bytes", hostile.len());
        let err = check(&mut params(hostile)).expect_err("4 GiB of codebooks");
        assert!(
            matches!(&err, PluginError::NonRetryable(m) if m.contains("codebooks")),
            "{err:?}"
        );
        // Every codebook is read, not only the first: the size adds up over them.
        check(&mut params(vorbis_headers(2, 13, 8))).expect("ordinary codebooks");
        assert!(check(&mut params(vorbis_headers(200, 13, 8))).is_err());
        // The decoder agrees on where codebooks end: it gets past them, to the missing
        // rest of the header.
        let mut ordinary = params(vorbis_headers(2, 13, 8));
        ordinary.with_sample_rate(44_100);
        let err = symphonia::default::get_codecs()
            .make_audio_decoder(&ordinary, &AudioDecoderOptions::default())
            .err()
            .expect("the setup header stops after its codebooks");
        assert!(
            matches!(&err, SymphoniaError::IoError(_)),
            "the decoder stopped inside a codebook: {err}"
        );
    }

    #[test]
    fn a_packet_holding_the_whole_file_is_refused() {
        let err = check_packet(MAX_PACKET_BYTES + 1).expect_err("a giant packet");
        assert!(
            matches!(&err, PluginError::NonRetryable(m) if m.contains("audio packet of")),
            "{err:?}"
        );
        check_packet(48_000 * 8 * 3).expect("a second of 8-channel 24-bit audio");
    }

    #[test]
    fn streaming_matches_the_whole_clip_pipeline_byte_for_byte() {
        // Lengths around the resampler's chunk boundaries, clips shorter than the
        // startup delay, and a few seconds spanning hundreds of chunks.
        let lengths = [1, 7, 300, 1023, 1024, 1025, 2047, 2048, 2049, 4097, 130_001];
        for (rate, channels, cfg) in [
            (44_100, 2, serde_json::json!({})),
            (48_000, 1, serde_json::json!({})),
            (22_050, 2, serde_json::json!({"mono": false})),
            (8_000, 2, serde_json::json!({})),
            (16_000, 2, serde_json::json!({})),
            (16_000, 2, serde_json::json!({"mono": false})),
            (44_100, 1, serde_json::json!({"sample_rate": 48_000})),
            (44_100, 2, serde_json::json!({"max_duration_secs": 1})),
            (
                32_000,
                3,
                serde_json::json!({"mono": false, "sample_rate": 8_000}),
            ),
        ] {
            let cfg = VideoAudioConfig::parse(cfg).expect("config");
            for &frames in &lengths {
                let input = wav_frames(frames, rate, channels);
                let expected = reference::extract(input.clone(), &cfg);
                let got = streamed(input, &cfg);
                assert!(
                    got == expected,
                    "{frames} frames of {rate} Hz x{channels} with {cfg:?}: \
                     {} bytes streamed, {} bytes expected",
                    got.len(),
                    expected.len()
                );
            }
        }
    }

    #[test]
    fn a_packet_need_not_end_on_a_frame() {
        for cfg in [
            serde_json::json!({}),
            serde_json::json!({"mono": false}),
            serde_json::json!({"mono": false, "sample_rate": 44_100}),
        ] {
            let cfg = VideoAudioConfig::parse(cfg).expect("config");
            let input = wav_frames(9_001, 44_100, 2);
            let expected = reference::extract(input.clone(), &cfg);
            let (samples, channels, rate) = reference::decode(input, &cfg);

            let mut out = Cursor::new(Vec::new());
            {
                let mut sink =
                    Sink::new(&mut out, channels, rate, &cfg, &Bounds::default()).expect("sink");
                // Odd-sized pieces split frames across pushes.
                for piece in samples.chunks(777) {
                    sink.push(piece).expect("push");
                }
                sink.finish().expect("finish");
            }
            assert!(
                out.into_inner() == expected,
                "split packets changed the output with {cfg:?}"
            );
        }
    }
}
