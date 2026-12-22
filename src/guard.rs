//! The guard, the service it shares, the decorators and the exception of a refusal.

use std::{
    error::Error,
    fmt::{self, Write},
    marker::PhantomData,
    net::{IpAddr, SocketAddr},
    ops::Deref,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use ipnet::IpNet;
use pravel::{
    ContextType, GuardRejection, Handshake, HeaderName, HeaderValue, HttpException, MetadataKey,
    ModuleOptions, RpcException, injectable, prelude::*,
};
use sha2::{Digest, Sha256};

use crate::{
    client::{find_client, group, parse_network},
    options::{DEFAULT_NAME, ThrottlerConfigError, ThrottlerOptions},
    storage::{ErasedStorage, MemoryStorage, ThrottlerHit},
};

/// Metadata of [`throttle`] and [`throttle_named`], under the name of the limit.
struct Override {
    /// How many requests are allowed.
    limit: u32,
    /// How long a request counts.
    ttl: Duration,
}

/// Metadata of [`skip_throttle`] and [`skip_throttle_named`], under the name of the limit.
struct Skipped(bool);

/// Sets the limit `default` of a route or controller (`@Throttle({ default: { limit, ttl } })`).
///
/// A `ttl` of zero switches a limit above 0 off without a word: no request still counts when the next one arrives.
pub fn throttle(limit: u32, ttl: Duration) -> Decorators {
    throttle_named(DEFAULT_NAME, limit, ttl)
}

/// Sets a named limit of a route or controller (`@Throttle({ name: { limit, ttl } })`).
///
/// A `ttl` of zero switches a limit above 0 off without a word: no request still counts when the next one arrives.
pub fn throttle_named(name: &'static str, limit: u32, ttl: Duration) -> Decorators {
    Decorators::new().set_metadata(&MetadataKey::new(name), Override { limit, ttl })
}

/// Switches the limit `default` off (`@SkipThrottle()`).
pub fn skip_throttle() -> Decorators {
    skip_throttle_named(DEFAULT_NAME, true)
}

/// Switches a named limit off, or on again with `false` (`@SkipThrottle({ name: false })`).
pub fn skip_throttle_named(name: &'static str, skip: bool) -> Decorators {
    Decorators::new().set_metadata(&MetadataKey::new(name), Skipped(skip))
}

/// A client is over a limit (`ThrottlerException`). Extends `HttpException` with the status 429.
#[derive(Debug)]
pub struct ThrottlerException(HttpException);

impl ThrottlerException {
    /// Creates the exception with a message.
    fn new(message: &str) -> Self {
        Self(HttpException::new(message, StatusCode::TOO_MANY_REQUESTS))
    }
}

impl Deref for ThrottlerException {
    type Target = HttpException;

    /// Returns the inner exception, as the subclass inherits its members in NestJS.
    fn deref(&self) -> &HttpException {
        &self.0
    }
}

impl fmt::Display for ThrottlerException {
    /// Writes the message.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

impl Error for ThrottlerException {
    /// Returns the inner `HttpException`, the "parent class".
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        Some(&self.0)
    }
}

/// A configured limit with the names of its headers.
struct Limit {
    /// The name.
    name: &'static str,
    /// How many requests are allowed.
    limit: u32,
    /// How long a request counts.
    ttl: Duration,
    /// How long to refuse, `None` to follow the `ttl` in use.
    block_duration: Option<Duration>,
    /// `X-RateLimit-Limit`.
    limit_header: HeaderName,
    /// `X-RateLimit-Remaining`.
    remaining_header: HeaderName,
    /// `X-RateLimit-Reset`.
    reset_header: HeaderName,
    /// `Retry-After`.
    retry_header: HeaderName,
}

/// Checked options, shared by the guard. The marker `O` is the `forRoot` of the application.
pub struct ThrottlerService<O> {
    /// The options as given.
    options: Arc<ThrottlerOptions>,
    /// The limits, by ascending `ttl`.
    limits: Vec<Limit>,
    /// The trusted proxies.
    trusted: Vec<IpNet>,
    /// Where requests are counted.
    storage: Arc<dyn ErasedStorage>,
    /// Whether an ignored `X-Forwarded-For` was reported.
    warned: AtomicBool,
    /// Ties the service to its options.
    marker: PhantomData<fn() -> O>,
}

#[injectable]
impl<O: ModuleOptions<Options = ThrottlerOptions>> ThrottlerService<O> {
    /// Checks the options (`ThrottlerGuard.onModuleInit`). Fails with a [`ThrottlerConfigError`].
    pub fn new(options: Arc<ThrottlerOptions>) -> Result<Self> {
        let limits = compile_limits(&options)?;
        let trusted = compile_proxies(&options.trusted_proxies)?;
        if !(1..=128).contains(&options.ipv6_prefix) {
            return Err(ThrottlerConfigError::new("the IPv6 prefix is 1 to 128 bits long").into());
        }
        let storage = match &options.storage {
            Some(storage) => storage.clone(),
            None => Arc::new(MemoryStorage::new()),
        };
        Ok(Self {
            options,
            limits,
            trusted,
            storage,
            warned: AtomicBool::new(false),
            marker: PhantomData,
        })
    }
}

/// Checks the limits (TH-X1 to TH-X4), sorts them by ascending `ttl` (TH-1) and names their headers.
fn compile_limits(options: &ThrottlerOptions) -> Result<Vec<Limit>> {
    let throttlers = &options.throttlers;
    if throttlers.is_empty() {
        return Err(ThrottlerConfigError::new("no limit is given. Add a `Throttler`").into());
    }
    let mut limits: Vec<Limit> = Vec::with_capacity(throttlers.len());
    for throttler in throttlers {
        let name = throttler.name;
        // Names of headers ignore case.
        if limits
            .iter()
            .any(|limit| limit.name.eq_ignore_ascii_case(name))
        {
            return Err(ThrottlerConfigError::new(format!(
                "two limits are called `{name}`. Give each `Throttler` its own name"
            ))
            .into());
        }
        let bad_name = || {
            ThrottlerConfigError::new(format!(
                "`{name}` cannot be part of a header name. Use letters, digits and `-`"
            ))
        };
        let valid = |c: char| c.is_ascii_alphanumeric() || c == '-';
        if name.is_empty() || !name.chars().all(valid) {
            return Err(bad_name().into());
        }
        if throttler.ttl.is_zero() {
            return Err(ThrottlerConfigError::new(format!("the `ttl` of `{name}` is zero")).into());
        }
        let suffix = if name == DEFAULT_NAME {
            String::new()
        } else {
            format!("-{name}")
        };
        let header =
            |base: &str| HeaderName::try_from(format!("{base}{suffix}")).map_err(|_| bad_name());
        limits.push(Limit {
            name,
            limit: throttler.limit,
            ttl: throttler.ttl,
            block_duration: throttler.block_duration,
            limit_header: header("x-ratelimit-limit")?,
            remaining_header: header("x-ratelimit-remaining")?,
            reset_header: header("x-ratelimit-reset")?,
            retry_header: header("retry-after")?,
        });
    }
    // Stable, so equal ones keep the order given.
    limits.sort_by_key(|limit| limit.ttl);
    Ok(limits)
}

/// Parses the trusted proxies (TH-X5, TH-X6).
fn compile_proxies(proxies: &[String]) -> Result<Vec<IpNet>> {
    proxies
        .iter()
        .map(|text| {
            let Some(network) = parse_network(text) else {
                return Err(ThrottlerConfigError::new(format!(
                    "`{text}` is not an address or a network, such as `10.0.0.0/8`"
                ))
                .into());
            };
            if network.prefix_len() == 0 {
                return Err(ThrottlerConfigError::new(format!(
                    "`{text}` trusts every client to name its own address. List the addresses of the proxies"
                ))
                .into());
            }
            Ok(network)
        })
        .collect()
}

impl<O: ModuleOptions<Options = ThrottlerOptions>> ThrottlerService<O> {
    /// Counts the request against each limit and sets the headers. Fails with the refusal of the context when a
    /// limit is passed, or with the error of the store.
    async fn check(&self, ctx: &ExecutionContext) -> Result<()> {
        // Refusing the handler that cleans up after a connection would only prevent the cleanup (TH-40).
        let has_left = ctx
            .extension::<Handshake>()
            .is_some_and(|handshake| handshake.has_left());
        if has_left || self.options.skip_if.as_ref().is_some_and(|skip| skip(ctx)) {
            return Ok(());
        }
        let mut tracker = None;
        for limit in &self.limits {
            let Some((allowed, ttl)) = in_use(limit, ctx) else {
                continue;
            };
            let tracker = match &mut tracker {
                Some(tracker) => tracker,
                empty => match self.tracker(ctx)? {
                    Some(found) => empty.insert(found),
                    None => return Ok(()),
                },
            };
            let key = hash([
                ctx.get_class().type_name(),
                ctx.get_handler().name(),
                limit.name,
                tracker,
            ]);
            let hit = ThrottlerHit {
                key: &key,
                throttler: limit.name,
                ttl,
                limit: allowed,
                block_duration: limit.block_duration.unwrap_or(ttl),
            };
            let record = self.storage.increment(hit).await?;
            if record.is_blocked {
                if self.options.set_headers {
                    let wait = seconds(record.time_to_block_expire);
                    ctx.set_response_header(limit.retry_header.clone(), wait);
                }
                return Err(self.refusal(ctx));
            }
            if self.options.set_headers {
                let remaining = allowed.saturating_sub(record.total_hits);
                ctx.set_response_header(limit.limit_header.clone(), HeaderValue::from(allowed));
                ctx.set_response_header(
                    limit.remaining_header.clone(),
                    HeaderValue::from(remaining),
                );
                ctx.set_response_header(limit.reset_header.clone(), seconds(record.time_to_expire));
            }
        }
        Ok(())
    }

    /// Returns what the request is counted by (TH-5): the text of `tracker`, else the address. `None` for an RPC
    /// message without a text, which is not limited (TH-41). Fails when an HTTP context has no request.
    fn tracker(&self, ctx: &ExecutionContext) -> Result<Option<String>> {
        if let Some(text) = self.options.tracker.as_ref().and_then(|own| own(ctx)) {
            return Ok(Some(format!("t:{text}")));
        }
        let client = match ctx.get_type() {
            ContextType::Rpc => return Ok(None),
            ContextType::Http => {
                let headers = &ctx.switch_to_http()?.get_request().headers();
                let peer = ctx.extension::<SocketAddr>().map(|peer| peer.ip());
                find_client(peer, headers, &self.trusted)
            }
            _ => match ctx.extension::<Handshake>() {
                Some(handshake) => {
                    let head = handshake.head();
                    let peer = head.extensions.get::<SocketAddr>().map(SocketAddr::ip);
                    find_client(peer, &head.headers, &self.trusted)
                }
                None => return Ok(Some("ip:".to_owned())),
            },
        };
        if client.ignored_header && !self.warned.swap(true, Ordering::Relaxed) {
            tracing::warn!(
                "a request has `X-Forwarded-For` but its sender is not a trusted proxy, so the header is ignored. \
                 Behind a proxy all clients then share one limit: name the proxy in \
                 `ThrottlerOptions::trusted_proxies`"
            );
        }
        let address = client.address.map(|ip: IpAddr| {
            let grouped = group(ip, self.options.ipv6_prefix);
            grouped.to_string()
        });
        Ok(Some(format!("ip:{}", address.unwrap_or_default())))
    }

    /// Creates the error of a refusal for the kind of context.
    fn refusal(&self, ctx: &ExecutionContext) -> Exception {
        let message = self.options.error_message;
        if ctx.get_type() == ContextType::Rpc {
            return RpcException::new(message).into();
        }
        match ctx.extension::<GuardRejection>() {
            Some(GuardRejection(reject)) => reject(message),
            None => ThrottlerException::new(message).into(),
        }
    }
}

/// Returns how many requests the route allows in what time, or `None` when the limit is switched off. The handler
/// is asked before the controller (TH-2); `throttle*` replaces the number and the `ttl` (TH-3).
fn in_use(limit: &Limit, ctx: &ExecutionContext) -> Option<(u32, Duration)> {
    let reflector = Reflector;
    let targets: [&dyn MetadataTarget; 2] = [ctx.get_handler(), ctx.get_class()];
    let skipped = MetadataKey::<Skipped>::new(limit.name);
    if reflector
        .get_all_and_override(&skipped, &targets)
        .is_some_and(|skipped| skipped.0)
    {
        return None;
    }
    let key = MetadataKey::<Override>::new(limit.name);
    let own = reflector.get_all_and_override(&key, &targets);
    Some(own.map_or((limit.limit, limit.ttl), |own| (own.limit, own.ttl)))
}

/// Returns the SHA-256 of the parts, separated by a zero byte, in hexadecimal.
fn hash(parts: [&str; 4]) -> String {
    let mut digest = Sha256::new();
    for (index, part) in parts.iter().enumerate() {
        if index > 0 {
            digest.update([0]);
        }
        digest.update(part.as_bytes());
    }
    let mut text = String::with_capacity(64);
    for byte in digest.finalize() {
        // Writing to a `String` cannot fail.
        let _ = write!(text, "{byte:02x}");
    }
    text
}

/// Returns a header value with the duration in whole seconds, rounded up.
fn seconds(duration: Duration) -> HeaderValue {
    let started = u64::from(duration.subsec_nanos() > 0);
    HeaderValue::from(duration.as_secs().saturating_add(started))
}

/// Refuses requests over a limit (`ThrottlerGuard`). Register it as `APP_GUARD`, or with `use_guards`.
#[injectable]
pub struct ThrottlerGuard<O: ModuleOptions<Options = ThrottlerOptions>> {
    throttlers: Arc<ThrottlerService<O>>,
}

impl<O: ModuleOptions<Options = ThrottlerOptions>> ThrottlerGuard<O> {
    /// Creates the guard around the service, for `module.app_guard(ThrottlerGuard::new(service))`.
    pub fn new(throttlers: Arc<ThrottlerService<O>>) -> Self {
        Self { throttlers }
    }
}

impl<O: ModuleOptions<Options = ThrottlerOptions>> CanActivate for ThrottlerGuard<O> {
    /// Counts the request (`canActivate`). Allows it, or fails with a [`ThrottlerException`], with the error that
    /// the transport asks for, or with the error of the store.
    async fn can_activate(&self, ctx: &ExecutionContext) -> Result<bool> {
        self.throttlers.check(ctx).await.map(|()| true)
    }
}
