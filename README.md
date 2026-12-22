![Pravel Throttler: rate limits for each client and route](assets/banner.png)

# Pravel Throttler

[![CI](https://github.com/praveldev/throttler/actions/workflows/ci.yml/badge.svg)](https://github.com/praveldev/throttler/actions/workflows/ci.yml)
[![License: MIT OR Apache-2.0](https://img.shields.io/badge/license-MIT%20OR%20Apache--2.0-blue.svg)](#license)
[![Rust 1.100+](https://img.shields.io/badge/rust-1.100%2B-orange.svg)](Cargo.toml)

> **Status: in development and not ready for production.** `pravel-throttler` is an extension of [Pravel](https://github.com/praveldev/pravel), a Rust framework with the structure of NestJS. It is not on crates.io, and its API may change before 1.0.

`pravel-throttler` is the counterpart of `@nestjs/throttler`. Each limit counts for each client and route, and a client over it gets 429. Every Rust block on this page is a doctest.

```toml
pravel-throttler = { git = "https://github.com/praveldev/throttler" }
```

**An `APP_GUARD` protects gateways and connected microservices only with `inherit_app_config(true)`** (microservices, [gateways](https://github.com/praveldev/websockets)).

**Behind a proxy, set `trusted_proxies`.** Without it the client is the peer of the connection, which is the proxy, and all clients share one limit.

**The default store is in memory.** It counts for one node, and under pressure from very many clients it forgets counts and blocks early.

## A limit for every route

NestJS:

```ts
@Module({
  imports: [ThrottlerModule.forRoot([{ ttl: 60000, limit: 10 }])],
  providers: [{ provide: APP_GUARD, useClass: ThrottlerGuard }],
})
export class AppModule {}
```

pravel:

```rust
use std::time::Duration;

use pravel::prelude::*;
use pravel_testing::{Test, request};
use pravel_throttler::{
    Throttler, ThrottlerGuard, ThrottlerModule, ThrottlerOptions, skip_throttle, throttle,
};

/// The limits (`forRoot`).
pub struct Limits;

impl ModuleOptions for Limits {
    type Options = ThrottlerOptions;
    type Imports = ();

    /// One request a minute, and the proxies of the local network are trusted.
    async fn create((): ()) -> Result<ThrottlerOptions> {
        Ok(ThrottlerOptions::new([Throttler::new(1, Duration::from_secs(60))])
            .trusted_proxies(["10.0.0.0/8"]))
    }
}

/// Serves `/cats`.
#[controller("cats")]
impl CatsController {
    /// Limited as the module says.
    #[get]
    pub async fn find_all() {}

    /// Allows more (`@Throttle`).
    #[get("many")]
    #[apply(throttle(100, Duration::from_secs(60)))]
    pub async fn many() {}

    /// Not limited (`@SkipThrottle`).
    #[get("free")]
    #[apply(skip_throttle())]
    pub async fn free() {}
}

/// The application.
#[module(
    imports = [ThrottlerModule<Limits>],
    controllers = [CatsController],
    providers = [{ provide: APP_GUARD, use_class: ThrottlerGuard<Limits> }],
)]
pub struct AppModule;

/// The second request is refused.
#[pravel::main]
async fn main() -> Result<(), AppError> {
    let module = Test::create_testing_module::<AppModule>().compile().await?;
    let mut app = module.create_application();
    app.init().await?;
    let agent = request(&app);
    assert_eq!(agent.get("/cats").send().await.unwrap().status, StatusCode::OK);
    assert_eq!(agent.get("/cats").send().await.unwrap().status, StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(agent.get("/cats/free").send().await.unwrap().status, StatusCode::OK);
    app.close().await
}
```

Without macros, the guard is registered by hand from the service of the module:

```rust
use std::{sync::Arc, time::Duration};

use pravel::prelude::*;
use pravel_throttler::{Throttler, ThrottlerGuard, ThrottlerModule, ThrottlerOptions, ThrottlerService};

/// Names the options.
struct Limits;

impl ModuleOptions for Limits {
    type Options = ThrottlerOptions;
    type Imports = ();

    /// Ten requests a minute.
    async fn create((): ()) -> Result<ThrottlerOptions> {
        Ok(ThrottlerOptions::new([Throttler::new(10, Duration::from_secs(60))]))
    }
}

/// The application.
struct AppModule {
    throttlers: Arc<ThrottlerService<Limits>>,
}

impl Module for AppModule {
    type Imports = (Arc<ThrottlerModule<Limits>>,);

    /// Takes the service of the module.
    async fn create((limits,): Self::Imports) -> Result<Self> {
        Ok(Self { throttlers: limits.get() })
    }

    /// Registers the guard for every route (`APP_GUARD`).
    fn configure(self: &Arc<Self>, module: &mut ModuleBuilder) {
        module.app_guard(ThrottlerGuard::new(self.throttlers.clone()));
    }
}

/// Compiles.
fn main() {}
```

## Options

| NestJS | pravel |
|---|---|
| `{ name, ttl, limit, blockDuration }` | `Throttler::new(limit, ttl)` or `named(name, ..)`, then `block_duration(..)` |
| `getTracker` | `tracker(\|ctx\| ..)`, such as the id of the user; `None` falls back to the address |
| `skipIf` | `skip_if(..)` |
| `trust proxy` of Express | `trusted_proxies([..])`: addresses or networks |
| `ipv6SubnetPrefix` | `ipv6_subnet_prefix(n)`, 64 by default |
| `setHeaders`, `errorMessage` | `set_headers(..)`, `error_message(..)` |
| `storage` | `storage(..)`, a `ThrottlerStorage` of your own |
| `@Throttle`, `@SkipThrottle` | `throttle`, `throttle_named`, `skip_throttle`, `skip_throttle_named` |

`throttle(n, Duration::ZERO)` on a route switches the limit off there. Answers carry `X-RateLimit-Limit`, `-Remaining` and `-Reset`, and a refusal `Retry-After`; a named limit adds `-name` to each.

## Differences from NestJS

- Times are `Duration`s.
- A limit counts for each client, controller and handler, so two routes do not share it.
- A message of a microservice has no address: it is limited only when `tracker` returns a text for it.
- The refusal is a `ThrottlerException`, which extends `HttpException`; a gateway answers with its own error.

## Not supported yet

A store on Redis or another server (write `ThrottlerStorage`), limits that are computed from each request, and `generateKey`.

## For AI assistants

[skills/pravel-throttler](skills/pravel-throttler/SKILL.md) is an agent skill: one file with what an assistant needs to use this crate. Copy the folder to `.claude/skills/` of your project, or to the place where your tool looks for skills. Its Rust blocks run as tests. [AGENTS.md](AGENTS.md) is for assistants that work on this repository.

## Contributing

Issues and pull requests are welcome: see [CONTRIBUTING.md](CONTRIBUTING.md) and the [code of conduct](CODE_OF_CONDUCT.md). Report a vulnerability in private, as [SECURITY.md](SECURITY.md) describes. What changed is in the [changelog](CHANGELOG.md).

## License

Licensed under either of [Apache License, Version 2.0](LICENSE-APACHE) or [MIT license](LICENSE-MIT) at your option.

Unless you explicitly state otherwise, any contribution intentionally submitted for inclusion in `pravel-throttler` by you, as defined in the Apache-2.0 license, shall be dual licensed as above, without any additional terms or conditions.
