//! TH-X10: the guard needs `ThrottlerModule` among the imports of its module.

use std::time::Duration;

use pravel::{ModuleOptions, prelude::*};
use pravel_throttler::{Throttler, ThrottlerGuard, ThrottlerOptions};

/// The limits of the application.
pub struct Limits;

impl ModuleOptions for Limits {
    type Options = ThrottlerOptions;
    type Imports = ();

    /// Returns one limit.
    async fn create((): ()) -> Result<ThrottlerOptions> {
        Ok(ThrottlerOptions::new([Throttler::new(
            5,
            Duration::from_secs(1),
        )]))
    }
}

/// Uses the guard without the module that provides its service.
#[module(providers = [{ provide: APP_GUARD, use_class: ThrottlerGuard<Limits> }])]
pub struct AppModule;

/// Nothing to run.
fn main() {}
