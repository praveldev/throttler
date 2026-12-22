//! Counting requests: the [`ThrottlerStorage`] trait and the store in memory.

use std::{
    collections::{HashMap, VecDeque},
    future::Future,
    mem,
    num::NonZeroUsize,
    sync::{Mutex, PoisonError},
    time::Duration,
};

use pravel::{BoxFuture, Result};
use tokio::time::Instant;

/// How many entries [`MemoryStorage::new`] keeps.
const DEFAULT_MAX_ENTRIES: usize = 500_000;

/// Stands in for durations that the clock cannot add, about a hundred years.
const FOREVER: Duration = Duration::from_secs(100 * 365 * 24 * 60 * 60);

/// The least time between two warnings about forgotten counts.
const WARN_EVERY: Duration = Duration::from_secs(60);

/// Counts requests (`ThrottlerStorage`).
pub trait ThrottlerStorage: Send + Sync + 'static {
    /// Counts one request and tells where the client stands (`increment`). An error goes to the exception filters.
    fn increment(
        &self,
        hit: ThrottlerHit<'_>,
    ) -> impl Future<Output = Result<ThrottlerRecord>> + Send;
}

/// One request to count.
#[derive(Debug, Clone, Copy)]
#[non_exhaustive]
pub struct ThrottlerHit<'a> {
    /// SHA-256 of route, limit and client, in hexadecimal: the same on every node.
    pub key: &'a str,
    /// Name of the limit.
    pub throttler: &'a str,
    /// How long the request counts.
    pub ttl: Duration,
    /// How many are allowed.
    pub limit: u32,
    /// How long to refuse once the limit is passed.
    pub block_duration: Duration,
}

/// Where a client stands (`ThrottlerStorageRecord`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ThrottlerRecord {
    /// Requests that count now.
    pub total_hits: u32,
    /// Time until the window ends (`X-RateLimit-Reset`).
    pub time_to_expire: Duration,
    /// Whether this request is refused.
    pub is_blocked: bool,
    /// Time until requests are allowed again (`Retry-After`).
    pub time_to_block_expire: Duration,
}

/// [`ThrottlerStorage`] behind a trait object.
pub(crate) trait ErasedStorage: Send + Sync {
    /// Same as [`ThrottlerStorage::increment`].
    fn increment<'a>(&'a self, hit: ThrottlerHit<'a>) -> BoxFuture<'a, Result<ThrottlerRecord>>;
}

impl<S: ThrottlerStorage> ErasedStorage for S {
    /// Boxes the future of the store.
    fn increment<'a>(&'a self, hit: ThrottlerHit<'a>) -> BoxFuture<'a, Result<ThrottlerRecord>> {
        Box::pin(ThrottlerStorage::increment(self, hit))
    }
}

/// What is known about one key.
struct Entry {
    /// When each request that counts stops counting, the oldest first.
    hits: VecDeque<Instant>,
    /// When the window of `time_to_expire` ends.
    window_end: Instant,
    /// Until when requests are refused.
    blocked_until: Option<Instant>,
}

impl Entry {
    /// Creates an entry whose first window has ended, so that the first request starts one.
    fn new(now: Instant) -> Self {
        Self {
            hits: VecDeque::new(),
            window_end: now,
            blocked_until: None,
        }
    }

    /// Returns how many entries of the bound this key takes: one, and one for each request.
    fn weight(&self) -> usize {
        1 + self.hits.len()
    }

    /// Tells whether forgetting the entry would forget a request that counts or a block.
    fn is_live(&self, now: Instant) -> bool {
        self.blocked_until.is_some_and(|until| now < until)
            || self.hits.back().is_some_and(|end| now < *end)
    }

    /// Counts one request at `now` and tells where the client stands (TH-10 to TH-12).
    fn count(&mut self, hit: &ThrottlerHit<'_>, now: Instant) -> ThrottlerRecord {
        if now >= self.window_end {
            self.window_end = after(now, hit.ttl);
        }
        if self.blocked_until.is_some_and(|until| now >= until) {
            self.blocked_until = None;
            self.hits.clear();
        }
        while self.hits.front().is_some_and(|end| now >= *end) {
            self.hits.pop_front();
        }
        let limit = usize::try_from(hit.limit).unwrap_or(usize::MAX);
        let mut blocked_for = self.blocked_until.map(|until| until - now);
        if blocked_for.is_none() {
            if hit.block_duration.is_zero() {
                if self.hits.len() < limit {
                    self.hits.push_back(after(now, hit.ttl));
                } else {
                    let oldest = self.hits.front().map(|end| *end - now);
                    blocked_for = Some(oldest.unwrap_or(hit.ttl));
                }
            } else {
                self.hits.push_back(after(now, hit.ttl));
                if self.hits.len() > limit {
                    self.blocked_until = Some(after(now, hit.block_duration));
                    blocked_for = Some(hit.block_duration);
                }
            }
        }
        ThrottlerRecord {
            total_hits: u32::try_from(self.hits.len()).unwrap_or(u32::MAX),
            time_to_expire: self.window_end - now,
            is_blocked: blocked_for.is_some(),
            time_to_block_expire: blocked_for.unwrap_or_default(),
        }
    }
}

/// Returns `now + duration`, with a very long duration cut to one that the clock can add.
fn after(now: Instant, duration: Duration) -> Instant {
    now.checked_add(duration.min(FOREVER)).unwrap_or(now)
}

/// One of the two maps of the store.
type Entries = HashMap<Box<str>, Entry>;

/// The content of [`MemoryStorage`] behind its lock.
struct Generations {
    /// The keys used since the last exchange.
    current: Entries,
    /// The keys used before it, forgotten at the next one.
    previous: Entries,
    /// The sum of the weights of `current`.
    weight: usize,
    /// When the last exchange happened.
    since: Instant,
    /// The longest `ttl` or block seen.
    longest: Duration,
    /// When forgotten counts were reported last.
    warned: Option<Instant>,
}

impl Generations {
    /// Makes the current map the previous one and returns the old previous one, for the caller to drop outside the
    /// lock.
    fn exchange(&mut self, now: Instant) -> Entries {
        self.weight = 0;
        self.since = now;
        mem::replace(&mut self.previous, mem::take(&mut self.current))
    }
}

/// Counts in memory, for one node, with a bound on its size.
///
/// Under pressure from very many clients a count, or a block, can be forgotten early: memory is bounded first.
pub struct MemoryStorage {
    /// How many entries one map holds before the maps are exchanged.
    half: usize,
    /// The two maps. Never held across an await.
    generations: Mutex<Generations>,
}

impl MemoryStorage {
    /// Keeps at most about 500,000 entries: one for each key and one for each request that still counts.
    pub fn new() -> Self {
        Self::with_half(DEFAULT_MAX_ENTRIES / 2)
    }

    /// Same with another bound.
    pub fn with_max_entries(max: NonZeroUsize) -> Self {
        Self::with_half(max.get() / 2)
    }

    /// Creates a store whose maps hold `half` entries each, at least one.
    fn with_half(half: usize) -> Self {
        Self {
            half: half.max(1),
            generations: Mutex::new(Generations {
                current: Entries::new(),
                previous: Entries::new(),
                weight: 0,
                since: Instant::now(),
                longest: Duration::ZERO,
                warned: None,
            }),
        }
    }

    /// Counts one request (TH-10 to TH-14). The whole step runs under the lock, so concurrent requests cannot pass a
    /// limit together (TH-15).
    fn count(&self, hit: &ThrottlerHit<'_>) -> ThrottlerRecord {
        // Both are dropped after the lock is released.
        let (mut aged, mut full) = (Entries::new(), Entries::new());
        let mut warn = false;
        let record;
        {
            let mut guard = self
                .generations
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            let generations = &mut *guard;
            let now = Instant::now();
            generations.longest = generations.longest.max(hit.ttl).max(hit.block_duration);
            if now - generations.since >= generations.longest {
                aged = generations.exchange(now);
            }
            let (key, mut entry, before) = match generations.current.remove_entry(hit.key) {
                Some((key, entry)) => {
                    let weight = entry.weight();
                    (key, entry, weight)
                }
                None => match generations.previous.remove_entry(hit.key) {
                    Some((key, entry)) => (key, entry, 0),
                    None => (Box::from(hit.key), Entry::new(now), 0),
                },
            };
            record = entry.count(hit, now);
            generations.weight = generations.weight - before + entry.weight();
            generations.current.insert(key, entry);
            if generations.weight >= self.half {
                full = generations.exchange(now);
                warn = generations.warned.is_none_or(|at| now - at >= WARN_EVERY);
            }
        }
        drop(aged);
        if warn && full.values().any(|entry| entry.is_live(Instant::now())) {
            self.generations
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .warned = Some(Instant::now());
            tracing::warn!(
                "the throttler store is full and forgot counts that were still running; more clients are active \
                 than it can hold"
            );
        }
        record
    }

    /// Returns how many entries the two maps hold, counted as the bound counts them.
    #[cfg(test)]
    pub(crate) fn entries(&self) -> usize {
        let generations = self
            .generations
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let maps = [&generations.current, &generations.previous];
        maps.iter()
            .flat_map(|map| map.values())
            .map(Entry::weight)
            .sum()
    }
}

impl Default for MemoryStorage {
    /// Same as [`MemoryStorage::new`].
    fn default() -> Self {
        Self::new()
    }
}

impl ThrottlerStorage for MemoryStorage {
    /// Counts in memory. Never fails.
    async fn increment(&self, hit: ThrottlerHit<'_>) -> Result<ThrottlerRecord> {
        Ok(self.count(&hit))
    }
}
