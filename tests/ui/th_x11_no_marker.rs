//! TH-X11: the guard takes the marker of the limits.

use pravel::prelude::*;
use pravel_throttler::ThrottlerGuard;

/// Names the guard without a marker.
#[module(providers = [{ provide: APP_GUARD, use_class: ThrottlerGuard }])]
pub struct AppModule;

/// Nothing to run.
fn main() {}
