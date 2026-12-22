---
name: pravel-throttler
description: "Rate limiting for Pravel (Rust), the counterpart of @nestjs/throttler. Use when adding a rate limit, throttle, 429 Too Many Requests, ThrottlerGuard, ThrottlerModule, @Throttle or @SkipThrottle."
---

# pravel-throttler

## Install

```toml
pravel = { git = "https://github.com/praveldev/pravel" }
pravel-throttler = { git = "https://github.com/praveldev/throttler" }
```

Or `pravel add pravel-throttler`. No features.

## Minimal example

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

## Common tasks

| Task | Code |
|---|---|
| Guard one controller only | `#[use_guards(ThrottlerGuard<Limits>)]` on it, without the `APP_GUARD` line |
| Several limits | `Throttler::named("short", 3, Duration::from_secs(1))` and more in `ThrottlerOptions::new([..])` |
| Block longer than the window | `.block_duration(duration)` on a `Throttler` (default: its `ttl`) |
| Change the `default` limit of a route or controller | `#[apply(throttle(10, ttl))]` |
| Change or skip a named limit | `#[apply(throttle_named("short", 10, ttl))]`, `#[apply(skip_throttle_named("short", true))]` |
| Count by something else than the address | `.tracker(\|ctx\| -> Option<String>)`; `None` falls back to the address |
| Do not limit some requests | `.skip_if(\|ctx\| -> bool)` |
| IPv6 clients | `.ipv6_subnet_prefix(n)` (default 64) |
| No headers, own message | `.set_headers(false)`, `.error_message("..")` |
| Shared store for several nodes | `.storage(MyStorage)` with `impl ThrottlerStorage` |

A store implements one method and returns `ThrottlerRecord { total_hits, time_to_expire, is_blocked, time_to_block_expire }`:

```text
async fn increment(&self, hit: ThrottlerHit<'_>) -> Result<ThrottlerRecord>
// hit.key, hit.throttler, hit.ttl, hit.limit, hit.block_duration
```

Answers carry `X-RateLimit-Limit`, `-Remaining` and `-Reset`, a refusal `Retry-After`; a named limit adds `-name` to each.

## Rules that are easy to get wrong

- Behind a proxy, set `trusted_proxies`. Without it the client is the proxy, and all clients share one limit. Name only your proxies: `X-Forwarded-For` counts from them.
- Do not let `tracker` return a value the client chooses freely: a new value is a new limit.
- `APP_GUARD` protects gateways and connected microservices only with `inherit_app_config(true)`.
- The default store is in memory: it counts for one node, and under very many clients it can forget counts and blocks early.
- A limit counts for each client, controller and handler; routes do not share one.
- `throttle` and `skip_throttle` act on the limit named `default` only. With named limits, use the `_named` forms.
- Limit names use letters, digits and `-` and are unique without regard to case; a `ttl` of zero in the options, no limit at all, or a network such as `0.0.0.0/0` stops the start.
- On a route, `throttle(n, Duration::ZERO)` with `n` above 0 switches the limit off.
- A microservice message has no address: it is limited only when `tracker` returns a text.
- A global guard counts every route, health probes too: mark those with `skip_throttle()`.

## Testing

As in the example: build the module with `pravel-testing`, send requests in process, and expect `TOO_MANY_REQUESTS`. Each test application has its own memory store.

## Do not

| NestJS habit | Write instead |
|---|---|
| `ttl: 60000` (milliseconds) | `Duration::from_secs(60)` |
| `ThrottlerModule.forRoot([..])` | A marker type with `ModuleOptions`, then `ThrottlerModule<Limits>` |
| `useClass: ThrottlerGuard` | `use_class: ThrottlerGuard<Limits>`: the type needs the marker |
| `app.set('trust proxy', ..)` | `ThrottlerOptions::trusted_proxies([..])` |
| Overriding `getTracker` in a subclass | `ThrottlerOptions::tracker(..)` |

Not supported: a ready store on Redis, limits computed from each request, and `generateKey`.
