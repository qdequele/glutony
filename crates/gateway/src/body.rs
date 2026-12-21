//! Reading an ingest body: one buffer, and a bound on how long a client may take.
//!
//! An upload holds its share of the in-flight budget
//! ([`UploadBudget`](crate::state::UploadBudget)) while it arrives, so a client that
//! stops sending, or drips a byte now and then, would keep every other upload out.
//! [`BodyWatch`] ends such a request with a 408: when no byte arrives for
//! `UPLOAD_IDLE_TIMEOUT_SECS`, or when the average rate since the start is below
//! `UPLOAD_MIN_RATE_KB` past the first [`RATE_GRACE`]. A slow but live client passes:
//! the defaults (30 s, 16 KiB/s) are well under a 2G/3G uplink.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use axum::body::Body;
use http_body_util::{BodyExt, LengthLimitError};
use tokio::time::Instant;

use crate::error::GatewayError;
use crate::state::GatewayConfig;

/// The average rate is not judged before this long: a connection may start slowly.
pub const RATE_GRACE: Duration = Duration::from_secs(30);

/// Up to here a body of unknown length is buffered by doubling. Past it the buffer goes
/// straight to the upload limit, which is what such a body is charged: growing a large
/// buffer would hold it twice while it is copied. Untouched pages cost no memory.
const GROW_BY_DOUBLING_BYTES: usize = 1024 * 1024;

/// How slowly an ingest body may arrive.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BodyPace {
    /// Longest wait for the next byte.
    pub idle: Option<Duration>,
    /// Lowest average rate, in bytes per second.
    pub min_rate: Option<u64>,
}

impl BodyPace {
    /// The pace [`GatewayConfig`] asks for; `0` turns a bound off.
    pub fn from_config(config: &GatewayConfig) -> Self {
        Self {
            idle: Some(config.upload_idle_timeout_secs)
                .filter(|s| *s > 0)
                .map(Duration::from_secs),
            min_rate: Some(config.upload_min_rate_kb.saturating_mul(1024)).filter(|r| *r > 0),
        }
    }
}

/// Follows the bytes of one body as they arrive.
#[derive(Debug, Clone)]
pub struct BodyWatch {
    pace: BodyPace,
    start: Instant,
    received: Arc<AtomicU64>,
    /// When the last byte came, in milliseconds since `start`.
    last_ms: Arc<AtomicU64>,
}

impl BodyWatch {
    /// Start the clock.
    pub fn new(pace: BodyPace) -> Self {
        Self {
            pace,
            start: Instant::now(),
            received: Arc::default(),
            last_ms: Arc::default(),
        }
    }

    /// `body`, with its bytes counted here.
    pub fn follow(&self, body: Body) -> Body {
        let watch = self.clone();
        Body::new(
            body.map_frame(move |frame| {
                // An empty frame is no progress.
                if let Some(data) = frame.data_ref().filter(|d| !d.is_empty()) {
                    watch.arrived(data.len() as u64);
                }
                frame
            })
            // `Body::new` wraps the error again: unwrap it first, so that axum still
            // recognises a body over the limit.
            .map_err(axum::Error::into_inner),
        )
    }

    fn arrived(&self, bytes: u64) {
        self.received.fetch_add(bytes, Ordering::Relaxed);
        let ms = u64::try_from(self.start.elapsed().as_millis()).unwrap_or(u64::MAX);
        self.last_ms.store(ms, Ordering::Relaxed);
    }

    /// Run `read`, which consumes the followed body, and give up on it with a 408 when
    /// the body does not keep the pace.
    pub async fn run<T>(
        &self,
        read: impl Future<Output = Result<T, GatewayError>>,
    ) -> Result<T, GatewayError> {
        tokio::select! {
            biased;
            done = read => done,
            slow = self.too_slow() => Err(slow),
        }
    }

    /// Resolves once the body has fallen behind.
    async fn too_slow(&self) -> GatewayError {
        loop {
            let idle_at = self.pace.idle.map(|idle| {
                let last = Duration::from_millis(self.last_ms.load(Ordering::Relaxed));
                self.start + last + idle
            });
            // When the average would reach the minimum if nothing more came.
            let slow_at = self.pace.min_rate.map(|rate| {
                let received = self.received.load(Ordering::Relaxed);
                self.start + Duration::from_secs(received / rate).max(RATE_GRACE)
            });
            let Some(deadline) = [idle_at, slow_at].into_iter().flatten().min() else {
                return std::future::pending().await;
            };
            if Instant::now() < deadline {
                tokio::time::sleep_until(deadline).await;
                continue;
            }
            return GatewayError::RequestTimeout(match (idle_at, self.pace) {
                (
                    Some(at),
                    BodyPace {
                        idle: Some(idle), ..
                    },
                ) if at == deadline => format!(
                    "no byte of the request body arrived for {} s \
                     (UPLOAD_IDLE_TIMEOUT_SECS); send it again",
                    idle.as_secs()
                ),
                _ => format!(
                    "the request body arrives at less than {} KiB/s on average \
                     (UPLOAD_MIN_RATE_KB); send it again over a faster connection, or \
                     send a `url` or `s3` reference",
                    self.pace.min_rate.unwrap_or_default() / 1024
                ),
            });
        }
    }
}

/// Whether a body error is the body limit's.
fn over_limit(err: &axum::Error) -> bool {
    let mut source = std::error::Error::source(err);
    while let Some(e) = source {
        if e.is::<LengthLimitError>() {
            return true;
        }
        source = e.source();
    }
    false
}

/// One contiguous buffer for a body, or a part of one, of at most `most` bytes. Growing
/// it never holds a large body twice.
#[derive(Debug)]
pub struct BodyBuffer {
    data: Vec<u8>,
    most: usize,
}

impl BodyBuffer {
    /// An empty buffer that takes up to `most` bytes.
    pub fn new(most: usize) -> Self {
        Self {
            data: Vec::new(),
            most,
        }
    }

    /// Append `chunk`; past `most`, a 413.
    pub fn push(&mut self, chunk: &[u8]) -> Result<(), GatewayError> {
        let len = self.data.len() + chunk.len();
        if len > self.most {
            return Err(too_large());
        }
        if len > self.data.capacity() {
            self.reserve(if len > GROW_BY_DOUBLING_BYTES {
                self.most
            } else {
                (self.data.capacity() * 2)
                    .min(GROW_BY_DOUBLING_BYTES)
                    .clamp(len, self.most)
            })?;
        }
        self.data.extend_from_slice(chunk);
        Ok(())
    }

    /// Make the buffer hold `capacity` bytes, exactly.
    fn reserve(&mut self, capacity: usize) -> Result<(), GatewayError> {
        let more = capacity.saturating_sub(self.data.len());
        self.data.try_reserve_exact(more).map_err(|e| {
            GatewayError::Overloaded(format!("no memory for the request body ({e}); retry later"))
        })
    }

    /// What was received.
    pub fn into_vec(self) -> Vec<u8> {
        self.data
    }
}

fn too_large() -> GatewayError {
    GatewayError::TooLarge("request body exceeds the configured size limit".into())
}

/// Read `body` into a single buffer of at most `limit` bytes, each frame freed once
/// copied, so the body is held once. `declared` is its `Content-Length`.
pub async fn read_body(
    mut body: Body,
    declared: Option<u64>,
    limit: usize,
) -> Result<Vec<u8>, GatewayError> {
    let declared = declared.and_then(|len| usize::try_from(len).ok());
    let mut buf = BodyBuffer::new(limit);
    if let Some(len) = declared {
        buf.reserve(len.min(limit))?;
    }
    while let Some(frame) = body.frame().await {
        let frame = frame.map_err(|e| {
            if over_limit(&e) {
                too_large()
            } else {
                GatewayError::BadRequest(format!("cannot read request body: {e}"))
            }
        })?;
        // Anything else is trailers.
        if let Some(data) = frame.data_ref() {
            buf.push(data)?;
        }
    }
    Ok(buf.into_vec())
}

#[cfg(test)]
mod tests {
    use super::*;

    const KIB: u64 = 1024;

    #[tokio::test]
    async fn a_body_is_read_into_one_exact_buffer() {
        let data = vec![7u8; 100_000];
        let buf = read_body(Body::from(data.clone()), Some(100_000), 1 << 20)
            .await
            .unwrap();
        assert_eq!(buf, data);
        assert_eq!(
            buf.capacity(),
            100_000,
            "allocated once, at the declared size"
        );
        // Without a length it grows, never past the limit.
        let buf = read_body(Body::from(data.clone()), None, 100_000)
            .await
            .unwrap();
        assert_eq!(buf, data);
        assert!(buf.capacity() <= 100_000, "never past the limit");
        let err = read_body(Body::from(data), None, 99_999).await.unwrap_err();
        assert!(matches!(err, GatewayError::TooLarge(_)), "{err:?}");
    }

    #[test]
    fn a_large_buffer_of_unknown_length_is_reserved_once() {
        // Growing it by doubling would hold it twice while it moves.
        let most = 4 * GROW_BY_DOUBLING_BYTES;
        let mut buf = BodyBuffer::new(most);
        let chunk = vec![1u8; 64 * 1024];
        for _ in 0..17 {
            buf.push(&chunk).unwrap();
        }
        assert_eq!(buf.data.capacity(), most);
        let ptr = buf.data.as_ptr();
        for _ in 0..40 {
            buf.push(&chunk).unwrap();
        }
        assert_eq!(buf.data.as_ptr(), ptr, "the buffer moved");
    }

    /// Receive `chunk` bytes every `every`, `times` times, on a paused clock, and say
    /// how the watch ended it, if it did.
    async fn drip(chunk: u64, every: Duration, times: usize) -> Option<String> {
        let watch = BodyWatch::new(BodyPace::from_config(&GatewayConfig::default()));
        let sender = watch.clone();
        watch
            .run(async move {
                for _ in 0..times {
                    tokio::time::sleep(every).await;
                    sender.arrived(chunk);
                }
                Ok(())
            })
            .await
            .err()
            .map(|e| {
                assert_eq!(e.status(), axum::http::StatusCode::REQUEST_TIMEOUT);
                assert_eq!(e.code(), "request_timeout");
                e.to_string()
            })
    }

    #[tokio::test(start_paused = true)]
    async fn a_stalled_or_dripping_body_is_given_up_and_a_slow_one_is_not() {
        let secs = Duration::from_secs;
        // 200 kbit/s for 30 minutes, and a 25 s hole every 25 s that still averages out.
        assert_eq!(drip(25 * KIB, secs(1), 1800).await, None);
        assert_eq!(drip(1024 * KIB, secs(25), 100).await, None);
        // Slow at first is fine: nothing is averaged before the grace.
        assert_eq!(drip(1, secs(5), 5).await, None);

        let started = Instant::now();
        let idle = drip(1024 * KIB, secs(31), 1).await.unwrap();
        assert!(idle.contains("UPLOAD_IDLE_TIMEOUT_SECS"), "{idle}");
        assert_eq!(started.elapsed().as_secs(), 30);
        // One byte a second never idles.
        let started = Instant::now();
        let slow = drip(1, secs(1), 100_000).await.unwrap();
        assert!(slow.contains("UPLOAD_MIN_RATE_KB"), "{slow}");
        assert!(started.elapsed() <= RATE_GRACE + secs(1));
    }

    #[tokio::test(start_paused = true)]
    async fn zero_turns_the_pace_off() {
        let watch = BodyWatch::new(BodyPace::from_config(&GatewayConfig {
            upload_idle_timeout_secs: 0,
            upload_min_rate_kb: 0,
            ..GatewayConfig::default()
        }));
        let day = tokio::time::sleep(Duration::from_secs(86_400));
        watch
            .run(async {
                day.await;
                Ok(())
            })
            .await
            .unwrap();
    }
}
