//! Reading an ingest body: one buffer, charged as it fills, and a bound on how long a
//! client may take.
//!
//! [`BodyMeter`] adds each byte to the request's share of the in-flight budget
//! ([`crate::budget`]) as it arrives, and leaves the rest of the body unread while there
//! is no room for it.
//!
//! What arrived is held until the end, so a client that stops sending, or drips a byte
//! now and then, keeps memory from others. The meter ends such a request with a 408. Only
//! the time spent waiting for the client counts, not for the budget:
//!
//! - once it holds [`LARGE_BODY_BYTES`], a body that gets no byte for
//!   `UPLOAD_IDLE_TIMEOUT_SECS`, or arrives slower than `UPLOAD_MIN_RATE_KB` on average.
//!   A small one may be as slow as its link (GPRS and EDGE are under the default) or
//!   wait for its producer;
//! - any body still not there after [`TOTAL_GRACE`], unless it averages
//!   [`TOTAL_RATE_FACTOR`] times `UPLOAD_MIN_RATE_KB`: 48 minutes for 500 MiB with the
//!   defaults.
//!
//! [`drain_refused`] lets a client that is still sending read why it was refused.

use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use axum::body::{Body, Bytes, HttpBody};
use axum::extract::Request;
use axum::http::StatusCode;
use axum::http::header::{CONTENT_LENGTH, EXPECT};
use axum::middleware::Next;
use axum::response::Response;
use futures::stream;
use http_body_util::{BodyExt, LengthLimitError};
use tokio::time::Instant;

use crate::budget::UploadReservation;
use crate::error::GatewayError;
use crate::state::GatewayConfig;

/// From here a body holds enough for its pace to matter to the others.
pub const LARGE_BODY_BYTES: u64 = 8 * 1024 * 1024;

/// Any body may take this long, however slow.
pub const TOTAL_GRACE: Duration = Duration::from_secs(15 * 60);
/// Past [`TOTAL_GRACE`] a body has to average this many times the minimum rate.
pub const TOTAL_RATE_FACTOR: u64 = 16;

/// Up to here a body of unknown length is buffered by doubling. Past it the buffer goes
/// straight to the upload limit: growing a large buffer would hold it twice while it is
/// copied. Untouched pages cost no memory.
const GROW_BY_DOUBLING_BYTES: usize = 1024 * 1024;

/// Most of a refused body that is read to let the client get the answer, and for how long.
const DRAIN_BYTES: u64 = 64 * 1024 * 1024;
const DRAIN_TIME: Duration = Duration::from_secs(5);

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

/// Follows one body as it arrives. See the [module](self).
#[derive(Debug)]
pub struct BodyMeter {
    pace: BodyPace,
    room: UploadReservation,
    received: u64,
    /// Time spent waiting for the client, in all and since its last byte.
    waited: Duration,
    quiet: Duration,
    refused: Refused,
}

/// Why a [`BodyMeter`] ended its body: the readers in between only pass on text.
#[derive(Debug, Clone, Default)]
pub struct Refused(Arc<Mutex<Option<GatewayError>>>);

impl Refused {
    /// The meter's reason, or `other` when the body ended for another one.
    pub fn or(&self, other: GatewayError) -> GatewayError {
        let mut refused = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        refused.take().unwrap_or(other)
    }
}

impl BodyMeter {
    /// A meter that charges `room`.
    pub fn new(pace: BodyPace, room: UploadReservation) -> Self {
        Self {
            pace,
            room,
            received: 0,
            waited: Duration::ZERO,
            quiet: Duration::ZERO,
            refused: Refused::default(),
        }
    }

    /// Where to find why the body ended.
    pub fn refused(&self) -> Refused {
        self.refused.clone()
    }

    /// `body`, metered.
    pub fn follow(self, body: Body) -> Body {
        Body::from_stream(stream::try_unfold(
            (self, body),
            async |(mut meter, mut body)| {
                let data = meter.next(&mut body).await?;
                Ok::<_, axum::BoxError>(data.map(|data| (data, (meter, body))))
            },
        ))
    }

    /// The next bytes of `body`, once there is room for them.
    async fn next(&mut self, body: &mut Body) -> Result<Option<Bytes>, axum::BoxError> {
        loop {
            let (left, slow) = self.time_left();
            let asked = Instant::now();
            let Ok(frame) = tokio::time::timeout(left, body.frame()).await else {
                return Err(self.refuse(self.too_slow(slow)));
            };
            let took = asked.elapsed();
            self.waited += took;
            self.quiet += took;
            let Some(frame) = frame else {
                return Ok(None);
            };
            // `Body::from_stream` wraps the error again: unwrap it first, so that axum
            // still recognises a body over the limit. Anything but data is trailers, and
            // an empty frame is no progress.
            let frame = frame.map_err(axum::Error::into_inner)?;
            if let Ok(data) = frame.into_data()
                && !data.is_empty()
            {
                self.quiet = Duration::ZERO;
                self.received += data.len() as u64;
                if let Err(e) = self.room.cover(self.received).await {
                    return Err(self.refuse(e));
                }
                return Ok(Some(data));
            }
        }
    }

    /// How long the client may still take to send something, and which bound says so.
    fn time_left(&self) -> (Duration, Slow) {
        let at_rate = |rate: u64| Duration::from_secs(self.received / rate);
        let large = self.received >= LARGE_BODY_BYTES;
        let idle = self.pace.idle.filter(|_| large);
        let rate = self.pace.min_rate.filter(|_| large);
        let total = self.pace.min_rate;
        [
            idle.map(|idle| (idle.saturating_sub(self.quiet), Slow::Idle)),
            rate.map(|rate| (at_rate(rate).saturating_sub(self.waited), Slow::Rate)),
            total.map(|rate| {
                let most = TOTAL_GRACE + at_rate(rate.saturating_mul(TOTAL_RATE_FACTOR));
                (most.saturating_sub(self.waited), Slow::Total)
            }),
        ]
        .into_iter()
        .flatten()
        .min_by_key(|(left, _)| *left)
        .unwrap_or((Duration::MAX, Slow::Idle))
    }

    fn too_slow(&self, slow: Slow) -> GatewayError {
        const OR: &str = "send it again over a faster connection, or send a `url` or `s3` \
                          reference";
        GatewayError::RequestTimeout(match slow {
            Slow::Idle => format!(
                "no byte of the request body arrived for {} s (UPLOAD_IDLE_TIMEOUT_SECS); \
                 send it again",
                self.pace.idle.unwrap_or_default().as_secs()
            ),
            Slow::Rate => format!(
                "the request body arrives at less than {} KiB/s on average \
                 (UPLOAD_MIN_RATE_KB); {OR}",
                self.pace.min_rate.unwrap_or_default() / 1024
            ),
            Slow::Total => format!(
                "the request body is still not complete after {} minutes; {OR}",
                self.waited.as_secs() / 60
            ),
        })
    }

    /// The error that ends the body, the original kept aside.
    fn refuse(&self, e: GatewayError) -> axum::BoxError {
        let text = e.to_string();
        *(self.refused.0.lock()).unwrap_or_else(PoisonError::into_inner) = Some(e);
        text.into()
    }
}

/// Which bound a body is held to.
#[derive(Debug, Clone, Copy)]
enum Slow {
    Idle,
    Rate,
    Total,
}

/// Read what a refused request still sends, within [`DRAIN_BYTES`] and [`DRAIN_TIME`],
/// before the answer goes out. The connection closes after an answer that comes before
/// the end of the body, and a client that is still writing then sees a broken pipe
/// instead of the answer.
///
/// Not for a client that waits for a `100 Continue`: it has sent nothing, and reading
/// would ask it to. Nor for one that stalled.
pub async fn drain_refused(req: Request, next: Next) -> Response {
    let declared = (req.headers().get(CONTENT_LENGTH))
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.parse::<u64>().ok());
    if req.headers().contains_key(EXPECT)
        || declared.is_some_and(|len| len > DRAIN_BYTES)
        || req.body().is_end_stream()
    {
        return next.run(req).await;
    }
    let unread = Arc::default();
    let req = req.map(|body| keep_unread(body, &unread));
    let response = next.run(req).await;
    let status = response.status();
    if status.is_success() || status == StatusCode::REQUEST_TIMEOUT {
        return response;
    }
    let body = (unread.lock())
        .unwrap_or_else(PoisonError::into_inner)
        .take();
    if let Some(mut body) = body {
        let drain = async {
            let mut left = DRAIN_BYTES;
            while let Some(Ok(frame)) = body.frame().await {
                let len = frame.data_ref().map_or(0, |data| data.len() as u64);
                match left.checked_sub(len) {
                    Some(rest) => left = rest,
                    None => break,
                }
            }
        };
        // Out of time: the client gets the answer if it looks for one.
        let _ = tokio::time::timeout(DRAIN_TIME, drain).await;
    }
    response
}

type Unread = Arc<Mutex<Option<Body>>>;

/// `body`, put in `unread` if it is dropped before its end.
fn keep_unread(body: Body, unread: &Unread) -> Body {
    struct Keep {
        body: Option<Body>,
        unread: Unread,
    }
    impl Drop for Keep {
        fn drop(&mut self) {
            *(self.unread.lock()).unwrap_or_else(PoisonError::into_inner) = self.body.take();
        }
    }
    let keep = Keep {
        body: Some(body),
        unread: unread.clone(),
    };
    Body::from_stream(stream::unfold(keep, async |mut keep| {
        loop {
            let frame = keep.body.as_mut()?.frame().await;
            match frame {
                Some(Ok(frame)) => {
                    if let Ok(data) = frame.into_data() {
                        return Some((Ok(data), keep));
                    }
                }
                Some(Err(e)) => {
                    keep.body = None;
                    return Some((Err(e.into_inner()), keep));
                }
                None => {
                    keep.body = None;
                    return None;
                }
            }
        }
    }))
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
            // Not before: a client that sends nothing costs nothing.
            if let Some(len) = declared.filter(|_| buf.data.capacity() == 0) {
                buf.reserve(len.min(limit))?;
            }
            buf.push(data)?;
        }
    }
    Ok(buf.into_vec())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::budget::UploadBudget;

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

    fn meter(config: &GatewayConfig) -> BodyMeter {
        let budget = UploadBudget::new(None, 0, Duration::ZERO);
        BodyMeter::new(
            BodyPace::from_config(config),
            budget.open(None, None, false),
        )
    }

    /// Receive `chunk` bytes every `every`, `times` times, on a paused clock; how the
    /// meter ended it, if it did, and when.
    async fn drip(chunk: u64, every: Duration, times: usize) -> Option<(String, u64)> {
        let started = Instant::now();
        let meter = meter(&GatewayConfig::default());
        let refused = meter.refused();
        let data = Bytes::from(vec![0; usize::try_from(chunk).unwrap()]);
        let body = Body::from_stream(stream::unfold(0, move |sent| {
            let data = data.clone();
            async move {
                if sent == times {
                    return None;
                }
                tokio::time::sleep(every).await;
                Some((Ok::<_, axum::BoxError>(data), sent + 1))
            }
        }));
        let mut body = meter.follow(body);
        while let Some(frame) = body.frame().await {
            if let Err(e) = frame {
                let e = refused.or(GatewayError::internal(e));
                assert_eq!(e.status(), StatusCode::REQUEST_TIMEOUT);
                assert_eq!(e.code(), "request_timeout");
                return Some((e.to_string(), started.elapsed().as_secs()));
            }
        }
        None
    }

    #[tokio::test(start_paused = true)]
    async fn a_large_body_that_stalls_or_drips_is_given_up() {
        let secs = Duration::from_secs;
        // 2 Mbit/s for 50 minutes, and 25 s holes that still average out.
        assert_eq!(drip(256 * KIB, secs(1), 3000).await, None);
        assert_eq!(drip(8 * 1024 * KIB, secs(25), 50).await, None);

        let (idle, after) = drip(LARGE_BODY_BYTES, secs(31), 2).await.unwrap();
        assert!(idle.contains("UPLOAD_IDLE_TIMEOUT_SECS"), "{idle}");
        assert_eq!(after, 31 + 30);
        // Never idle, but never done either.
        let (slow, after) = drip(15 * KIB, secs(1), 100_000).await.unwrap();
        assert!(slow.contains("UPLOAD_MIN_RATE_KB"), "{slow}");
        assert_eq!(after, 8 * 1024 / 15 + 1, "as soon as it is large");
        // Above the minimum rate, 500 MiB would take almost 8 hours.
        let (slow, after) = drip(17 * KIB, secs(1), 100_000).await.unwrap();
        assert!(slow.contains("minutes"), "{slow}");
        assert!((900..=1000).contains(&after), "{after}");
    }

    #[tokio::test(start_paused = true)]
    async fn a_small_body_may_be_slow_or_wait_for_its_producer() {
        let secs = Duration::from_secs;
        // 12 KB/s, what the attack on the first version measured as cut at 30 s.
        assert_eq!(drip(36_000, secs(3), 200).await, None);
        assert_eq!(drip(3_000_000, secs(200), 2).await, None);
        // But not for ever.
        let (_, after) = drip(1, secs(1), 100_000).await.unwrap();
        assert_eq!(after, 15 * 60);
    }

    #[tokio::test(start_paused = true)]
    async fn the_time_a_body_waits_for_the_budget_is_not_its_clients() {
        let budget = UploadBudget::new(Some(16 << 20), 14 << 20, Duration::from_secs(3600));
        let held = budget.open(None, Some(14 << 20), false);
        held.cover(5 << 20).await.unwrap();
        let room = budget.open(None, Some(10 << 20), false);
        let meter = BodyMeter::new(BodyPace::from_config(&GatewayConfig::default()), room);
        let chunks = (0..10).map(|_| Ok::<_, axum::BoxError>(Bytes::from(vec![0; 1 << 20])));
        let body = meter.follow(Body::from_stream(stream::iter(chunks)));
        let read = tokio::spawn(read_body(body, Some(10 << 20), 14 << 20));
        tokio::time::sleep(Duration::from_secs(1200)).await;
        assert!(!read.is_finished(), "it waits");
        drop(held);
        assert_eq!(read.await.unwrap().unwrap().len(), 10 << 20);
    }

    #[tokio::test(start_paused = true)]
    async fn zero_turns_the_pace_off() {
        let meter = meter(&GatewayConfig {
            upload_idle_timeout_secs: 0,
            upload_min_rate_kb: 0,
            ..GatewayConfig::default()
        });
        assert_eq!(meter.time_left().0, Duration::MAX);
    }
}
