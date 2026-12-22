//! Rate limits for pravel, the counterpart of `@nestjs/throttler`.
//!
//! - [`ThrottlerModule`] takes the limits from [`ThrottlerOptions`]; each [`Throttler`] allows a number of requests
//!   in a time, for each client and route.
//! - [`ThrottlerGuard`] refuses what is over a limit with a [`ThrottlerException`] (429).
//! - [`throttle`], [`throttle_named`], [`skip_throttle`] and [`skip_throttle_named`] change the limits of a route or
//!   controller.
//! - [`MemoryStorage`] counts on one node; implement [`ThrottlerStorage`] for several.
//!
//! The client is the peer of the connection. `X-Forwarded-For` counts only from the proxies named with
//! [`ThrottlerOptions::trusted_proxies`].

mod client;
mod guard;
mod options;
mod storage;
#[cfg(test)]
mod tests;

pub use guard::{
    ThrottlerException, ThrottlerGuard, ThrottlerService, skip_throttle, skip_throttle_named,
    throttle, throttle_named,
};
pub use options::{Throttler, ThrottlerConfigError, ThrottlerModule, ThrottlerOptions};
pub use storage::{MemoryStorage, ThrottlerHit, ThrottlerRecord, ThrottlerStorage};

/// Compiles the Rust blocks of the README as doctests.
#[cfg(doctest)]
#[doc = include_str!("../README.md")]
pub struct ReadmeDoctests;

/// Compiles the Rust blocks of the agent skill as doctests.
#[cfg(doctest)]
#[doc = include_str!("../skills/pravel-throttler/SKILL.md")]
pub struct SkillDoctests;
