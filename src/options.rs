//! The module, its options and the error for options that cannot be used.

use std::{error::Error, fmt, sync::Arc, time::Duration};

use pravel::{ExecutionContext, ModuleOptions, OptionsModule, module};

use crate::{
    ThrottlerService,
    storage::{ErasedStorage, ThrottlerStorage},
};

/// The name of a limit that has none.
pub(crate) const DEFAULT_NAME: &str = "default";

/// The message of a refusal, as in NestJS.
const DEFAULT_MESSAGE: &str = "ThrottlerException: Too Many Requests";

/// The IPv6 prefix that counts as one client by default.
const DEFAULT_IPV6_PREFIX: u8 = 64;

/// The function of [`ThrottlerOptions::tracker`].
pub(crate) type Tracker = Box<dyn Fn(&ExecutionContext) -> Option<String> + Send + Sync>;

/// The function of [`ThrottlerOptions::skip_if`].
pub(crate) type Skip = Box<dyn Fn(&ExecutionContext) -> bool + Send + Sync>;

/// Limits the requests of a client (`ThrottlerModule.forRoot`, `forRootAsync`). Exports [`ThrottlerService`], which
/// [`ThrottlerGuard`](crate::ThrottlerGuard) needs. The marker `O` is the `forRoot` of the application.
#[module(imports = [OptionsModule<O>], providers = [ThrottlerService<O>], exports = [ThrottlerService<O>])]
pub struct ThrottlerModule<O: ModuleOptions<Options = ThrottlerOptions>>;

/// One limit (`ThrottlerOptions` in NestJS).
#[derive(Debug, Clone)]
pub struct Throttler {
    /// The name, also the suffix of the headers.
    pub(crate) name: &'static str,
    /// How many requests are allowed in `ttl`.
    pub(crate) limit: u32,
    /// How long a request counts.
    pub(crate) ttl: Duration,
    /// How long to refuse, `None` to follow `ttl`.
    pub(crate) block_duration: Option<Duration>,
}

impl Throttler {
    /// Allows `limit` requests in `ttl` for each client and route, under the name `default`
    /// (`{ ttl, limit }`).
    pub fn new(limit: u32, ttl: Duration) -> Self {
        Self::named(DEFAULT_NAME, limit, ttl)
    }

    /// Same with a name, for several limits (`{ name, ttl, limit }`).
    pub fn named(name: &'static str, limit: u32, ttl: Duration) -> Self {
        Self {
            name,
            limit,
            ttl,
            block_duration: None,
        }
    }

    /// Refuses for this long once the limit is passed (`blockDuration`). As long as `ttl` by default. Zero refuses
    /// only until the oldest request expires.
    pub fn block_duration(self, duration: Duration) -> Self {
        Self {
            block_duration: Some(duration),
            ..self
        }
    }
}

/// Options of the module (`ThrottlerModuleOptions`).
pub struct ThrottlerOptions {
    /// The limits, in the order given.
    pub(crate) throttlers: Vec<Throttler>,
    /// The proxies whose `X-Forwarded-For` counts, as written.
    pub(crate) trusted_proxies: Vec<String>,
    /// What to count by instead of the address.
    pub(crate) tracker: Option<Tracker>,
    /// Which requests are not limited.
    pub(crate) skip_if: Option<Skip>,
    /// The IPv6 prefix that counts as one client.
    pub(crate) ipv6_prefix: u8,
    /// Whether responses get the headers.
    pub(crate) set_headers: bool,
    /// The message of a refusal.
    pub(crate) error_message: &'static str,
    /// The store, `None` for a store in memory.
    pub(crate) storage: Option<Arc<dyn ErasedStorage>>,
}

impl ThrottlerOptions {
    /// Applies these limits to every route the guard covers (`forRoot([..])`).
    pub fn new(throttlers: impl IntoIterator<Item = Throttler>) -> Self {
        Self {
            throttlers: throttlers.into_iter().collect(),
            trusted_proxies: Vec::new(),
            tracker: None,
            skip_if: None,
            ipv6_prefix: DEFAULT_IPV6_PREFIX,
            set_headers: true,
            error_message: DEFAULT_MESSAGE,
            storage: None,
        }
    }

    /// Trusts `X-Forwarded-For` from these proxies: addresses or networks such as `"10.0.0.0/8"` (`trust proxy`).
    /// None by default: the client is then the peer of the connection.
    pub fn trusted_proxies<'a>(mut self, proxies: impl IntoIterator<Item = &'a str>) -> Self {
        self.trusted_proxies
            .extend(proxies.into_iter().map(str::to_owned));
        self
    }

    /// Counts by this text instead of the address (`getTracker`), such as the id of the user. `None` falls back to
    /// the address.
    pub fn tracker(
        mut self,
        tracker: impl Fn(&ExecutionContext) -> Option<String> + Send + Sync + 'static,
    ) -> Self {
        self.tracker = Some(Box::new(tracker));
        self
    }

    /// Does not limit requests for which this returns `true` (`skipIf`).
    pub fn skip_if(
        mut self,
        skip: impl Fn(&ExecutionContext) -> bool + Send + Sync + 'static,
    ) -> Self {
        self.skip_if = Some(Box::new(skip));
        self
    }

    /// Counts IPv6 addresses by a prefix of this length (`ipv6SubnetPrefix`). 64 by default.
    pub fn ipv6_subnet_prefix(mut self, length: u8) -> Self {
        self.ipv6_prefix = length;
        self
    }

    /// Leaves the headers out when `false` (`setHeaders`).
    pub fn set_headers(mut self, enabled: bool) -> Self {
        self.set_headers = enabled;
        self
    }

    /// Replaces "ThrottlerException: Too Many Requests" (`errorMessage`).
    pub fn error_message(mut self, message: &'static str) -> Self {
        self.error_message = message;
        self
    }

    /// Counts in this store instead of a [`MemoryStorage`](crate::MemoryStorage), for several nodes (`storage`).
    pub fn storage(mut self, storage: impl ThrottlerStorage) -> Self {
        self.storage = Some(Arc::new(storage));
        self
    }
}

/// Options that cannot be used.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ThrottlerConfigError {
    /// What is wrong, in a sentence.
    message: String,
}

impl ThrottlerConfigError {
    /// Creates the error from a sentence.
    pub(crate) fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
        }
    }
}

impl fmt::Display for ThrottlerConfigError {
    /// Writes the sentence.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl Error for ThrottlerConfigError {}
