//! Tests named after the rules of the design notes, section 3.
//!
//! Time is paused tokio time, so nothing here depends on the speed of the machine.

use std::{
    cell::RefCell,
    io,
    net::{IpAddr, SocketAddr},
    num::NonZeroUsize,
    sync::{Arc, Mutex, Once},
    time::Duration,
};

use pravel::{
    App, ArgumentsHost, ClassInfo, ContextType, ExecutionContext, Factory, HandlerInfo, HeaderMap,
    HeaderValue, HttpRequest, Metadata, ModuleOptions, RpcException, RpcMessage, Value, module,
    prelude::*,
};
use pravel_testing::{Test, TestResponse, request};
use pravel_websockets::{
    WebSocketModule, WsAdapter, WsServer, on_connection, on_disconnect, subscribe_message,
};
use serde_json::json;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::Notify,
    time::{advance, timeout},
};

use crate::{
    MemoryStorage, Throttler, ThrottlerConfigError, ThrottlerException, ThrottlerGuard,
    ThrottlerHit, ThrottlerModule, ThrottlerOptions, ThrottlerRecord, ThrottlerService,
    ThrottlerStorage,
    client::{Client, find_client, group, parse_network},
    skip_throttle, skip_throttle_named, throttle, throttle_named,
};

/// How long a test over a socket waits for something that must happen.
const PATIENCE: Duration = Duration::from_secs(20);

/// A second.
const SECOND: Duration = Duration::from_secs(1);

/// A minute.
const MINUTE: Duration = Duration::from_secs(60);

// The log of a test.

thread_local! {
    /// What the current thread has logged.
    static LOGGED: RefCell<String> = const { RefCell::new(String::new()) };
}

/// Writes into the log of the current thread.
struct ThreadLog;

impl io::Write for ThreadLog {
    /// Appends the bytes as text.
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        LOGGED.with_borrow_mut(|log| log.push_str(&String::from_utf8_lossy(bytes)));
        Ok(bytes.len())
    }

    /// Does nothing.
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// Starts an empty log for this test. The subscriber is global: `tracing` caches per call site whether anyone
/// listens, which subscribers of single threads would spoil.
fn capture_log() {
    static INSTALLED: Once = Once::new();
    INSTALLED.call_once(|| {
        tracing_subscriber::fmt()
            .with_writer(|| ThreadLog)
            .try_init()
            .unwrap();
    });
    LOGGED.take();
}

/// Returns how many lines of the log contain the text.
fn logged(text: &str) -> usize {
    LOGGED.with_borrow(|log| log.lines().filter(|line| line.contains(text)).count())
}

// The application of the tests.

/// The marker of the module in these tests. Each test overrides the service with its own options.
struct Limits;

impl ModuleOptions for Limits {
    type Options = ThrottlerOptions;
    type Imports = ();

    /// Returns a limit that no test sees, because the service is replaced.
    async fn create((): ()) -> Result<ThrottlerOptions> {
        Ok(ThrottlerOptions::new([Throttler::new(1, SECOND)]))
    }
}

/// Routes with and without limits of their own.
#[controller("api")]
impl Api {
    fn constructor();

    /// Has the limits of the module.
    #[get("a")]
    pub fn a() -> &'static str {
        "a"
    }

    /// Has the limits of the module too.
    #[get("b")]
    pub fn b() -> &'static str {
        "b"
    }

    /// Replaces the limit `default`.
    #[get("own")]
    #[apply(throttle(1, Duration::from_secs(60)))]
    pub fn own() -> &'static str {
        "own"
    }

    /// Replaces both limits.
    #[get("both")]
    #[apply(throttle(7, Duration::from_secs(70)))]
    #[apply(throttle_named("short", 6, Duration::from_secs(6)))]
    pub fn both() -> &'static str {
        "both"
    }

    /// Fails after the guard has allowed it.
    #[get("missing")]
    pub fn missing() -> Result<&'static str> {
        Err(NotFoundException::new("nothing here").into())
    }

    /// Has no limit `default`.
    #[get("skipped")]
    #[apply(skip_throttle())]
    pub fn skipped() -> &'static str {
        "skipped"
    }
}

/// A controller without limits, with one route that takes one back.
#[controller("quiet")]
#[apply(skip_throttle())]
#[apply(skip_throttle_named("short", true))]
#[apply(throttle(1, Duration::from_secs(60)))]
impl Quiet {
    fn constructor();

    /// Is not limited.
    #[get("free")]
    pub fn free() -> &'static str {
        "free"
    }

    /// Has the limit `short` again.
    #[get("back")]
    #[apply(skip_throttle_named("short", false))]
    pub fn back() -> &'static str {
        "back"
    }

    /// Has the limit `default` again, with the numbers of the controller.
    #[get("default")]
    #[apply(skip_throttle_named("default", false))]
    pub fn default_again() -> &'static str {
        "default"
    }
}

/// The root module.
#[module(
    imports = [ThrottlerModule<Limits>],
    controllers = [Api, Quiet],
    providers = [{ provide: APP_GUARD, use_class: ThrottlerGuard<Limits> }],
)]
struct AppModule;

/// The two limits of most tests: two in a second and three in a minute, given out of order.
fn two_limits() -> [Throttler; 2] {
    [
        Throttler::new(3, MINUTE),
        Throttler::named("short", 2, SECOND),
    ]
}

/// Creates a service from options that are valid.
fn service(options: ThrottlerOptions) -> Arc<ThrottlerService<Limits>> {
    Arc::new(ThrottlerService::new(Arc::new(options)).unwrap())
}

/// Creates the application with these options, after `configure` has changed it, and initializes it.
async fn application_with(
    options: ThrottlerOptions,
    configure: impl FnOnce(&mut App<AppModule, AxumAdapter>),
) -> App<AppModule, AxumAdapter> {
    let module = Test::create_testing_module::<AppModule>()
        .override_provider::<ThrottlerService<Limits>>()
        .use_value(service(options))
        .compile()
        .await
        .unwrap();
    let mut app = module.create_application();
    configure(&mut app);
    app.init().await.unwrap();
    app
}

/// Creates the application with these options.
async fn application(options: ThrottlerOptions) -> App<AppModule, AxumAdapter> {
    application_with(options, |_| {}).await
}

/// Sends `GET path`.
async fn get(app: &App<AppModule, AxumAdapter>, path: &str) -> TestResponse {
    request(app).get(path).send().await.unwrap()
}

/// Returns the value of a response header, or `-`.
fn header<'a>(response: &'a TestResponse, name: &str) -> &'a str {
    response
        .headers
        .get(name)
        .map_or("-", |value| value.to_str().unwrap())
}

/// Returns `Limit/Remaining/Reset` of the limit with this header suffix.
fn counts(response: &TestResponse, suffix: &str) -> String {
    ["limit", "remaining", "reset"]
        .map(|part| header(response, &format!("x-ratelimit-{part}{suffix}")))
        .join("/")
}

// A store that remembers what it was asked.

/// One hit as a test sees it: key, name, limit, `ttl` and block in seconds.
type Seen = (String, String, u32, u64, u64);

/// Counts in memory and writes down every hit.
#[derive(Clone, Default)]
struct Recording {
    /// The hits so far.
    seen: Arc<Mutex<Vec<Seen>>>,
    /// Where they are counted.
    memory: Arc<MemoryStorage>,
}

impl Recording {
    /// Returns the hits so far and forgets them.
    fn take(&self) -> Vec<Seen> {
        std::mem::take(&mut self.seen.lock().unwrap())
    }

    /// Returns name and numbers of the hits so far and forgets them.
    fn numbers(&self) -> Vec<(String, u32, u64, u64)> {
        let seen = self.take().into_iter();
        seen.map(|(_, name, limit, ttl, block)| (name, limit, ttl, block))
            .collect()
    }
}

impl ThrottlerStorage for Recording {
    /// Writes the hit down and counts it.
    async fn increment(&self, hit: ThrottlerHit<'_>) -> Result<ThrottlerRecord> {
        self.seen.lock().unwrap().push((
            hit.key.to_owned(),
            hit.throttler.to_owned(),
            hit.limit,
            hit.ttl.as_secs(),
            hit.block_duration.as_secs(),
        ));
        self.memory.increment(hit).await
    }
}

/// A store that is down.
struct Down;

impl ThrottlerStorage for Down {
    /// Fails.
    async fn increment(&self, _hit: ThrottlerHit<'_>) -> Result<ThrottlerRecord> {
        Err(io::Error::other("the store is down").into())
    }
}

// Limits and keys over HTTP.

/// TH-1 and TH-21: limits are checked by ascending `ttl`; the one that blocks ends the request, the earlier ones have
/// counted, and a refusal has only the headers of the limits checked before.
#[tokio::test(start_paused = true)]
async fn th1_limits_are_checked_by_ascending_ttl() {
    let store = Recording::default();
    let app = application(ThrottlerOptions::new(two_limits()).storage(store.clone())).await;
    for _ in 0..2 {
        assert_eq!(get(&app, "/api/a").await.status, StatusCode::OK);
    }
    let names = |numbers: Vec<(String, u32, u64, u64)>| -> Vec<String> {
        numbers.into_iter().map(|hit| hit.0).collect()
    };
    assert_eq!(
        names(store.numbers()),
        ["short", "default", "short", "default"]
    );

    // `short` blocks: `default` is not asked.
    let refused = get(&app, "/api/a").await;
    assert_eq!(refused.status, StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(names(store.numbers()), ["short"]);
    assert_eq!(header(&refused, "retry-after-short"), "1");
    assert_eq!(header(&refused, "retry-after"), "-");
    assert_eq!(counts(&refused, "-short"), "-/-/-");
    assert_eq!(counts(&refused, ""), "-/-/-");

    // After the block `short` allows and has counted when `default` blocks.
    advance(2 * SECOND).await;
    assert_eq!(get(&app, "/api/a").await.status, StatusCode::OK);
    let refused = get(&app, "/api/a").await;
    assert_eq!(refused.status, StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(header(&refused, "retry-after"), "60");
    assert_eq!(counts(&refused, "-short"), "2/0/1");
    assert_eq!(counts(&refused, ""), "-/-/-");
}

/// TH-1: limits with the same `ttl` stay in the order given.
#[tokio::test(start_paused = true)]
async fn th1_equal_ttls_keep_their_order() {
    let store = Recording::default();
    let limits = [
        Throttler::named("z", 9, SECOND),
        Throttler::named("a", 9, SECOND),
    ];
    let app = application(ThrottlerOptions::new(limits).storage(store.clone())).await;
    get(&app, "/api/a").await;
    let names: Vec<String> = store.numbers().into_iter().map(|hit| hit.0).collect();
    assert_eq!(names, ["z", "a"]);
}

/// TH-2 and TH-3: `throttle*` of a route replaces number and `ttl`, both forms add up, and the block follows the new
/// `ttl` unless the `Throttler` set one.
#[tokio::test(start_paused = true)]
async fn th3_a_route_replaces_limit_and_ttl() {
    let store = Recording::default();
    let limits = [
        Throttler::new(3, MINUTE),
        Throttler::named("short", 2, SECOND).block_duration(5 * SECOND),
    ];
    let app = application(ThrottlerOptions::new(limits).storage(store.clone())).await;
    get(&app, "/api/a").await;
    get(&app, "/api/own").await;
    get(&app, "/api/both").await;
    let hit = |name: &str, limit, ttl, block| (name.to_owned(), limit, ttl, block);
    assert_eq!(
        store.numbers(),
        [
            hit("short", 2, 1, 5),
            hit("default", 3, 60, 60),
            hit("short", 2, 1, 5),
            hit("default", 1, 60, 60),
            hit("short", 6, 6, 5),
            hit("default", 7, 70, 70),
        ]
    );
}

/// TH-2 and TH-4: `skip_throttle` concerns `default` only, a method overrides its controller, and the metadata of the
/// controller applies where the method has none.
#[tokio::test(start_paused = true)]
async fn th4_skip_and_override_on_method_and_controller() {
    let store = Recording::default();
    let app = application(ThrottlerOptions::new(two_limits()).storage(store.clone())).await;
    let mut asked = Vec::new();
    for path in [
        "/api/skipped",
        "/quiet/free",
        "/quiet/back",
        "/quiet/default",
    ] {
        assert_eq!(get(&app, path).await.status, StatusCode::OK);
        asked.push((path, store.numbers()));
    }
    let hit = |name: &str, limit, ttl, block| vec![(name.to_owned(), limit, ttl, block)];
    assert_eq!(
        asked,
        [
            ("/api/skipped", hit("short", 2, 1, 1)),
            ("/quiet/free", Vec::new()),
            ("/quiet/back", hit("short", 2, 1, 1)),
            ("/quiet/default", hit("default", 1, 60, 60)),
        ]
    );
}

/// TH-4: a name that no `Throttler` has does nothing.
#[test]
fn th4_an_unknown_name_is_ignored() {
    let options = ThrottlerOptions::new([Throttler::new(1, SECOND)]);
    let guard = ThrottlerGuard::new(service(options));
    let mut metadata = Metadata::new();
    metadata.insert(&pravel::MetadataKey::new("other"), 1_u8);
    let ctx = context_with(http_host("10.0.0.1", &[]), "handler", metadata);
    assert!(block_on(guard.can_activate(&ctx)).unwrap());
    // The skip of another name leaves `default` alone.
    let _ = (
        skip_throttle_named("typo", true),
        throttle_named("typo", 1, SECOND),
    );
    assert!(block_on(guard.can_activate(&ctx)).is_err());
}

/// TH-5: routes count separately, and the key is the SHA-256 of the full class name, handler, name and
/// tracker.
#[tokio::test(start_paused = true)]
async fn th5_each_route_and_client_has_its_own_count() {
    let store = Recording::default();
    let user = |ctx: &ExecutionContext| {
        let headers = ctx.switch_to_http().ok()?.get_request().headers();
        Some(headers.get("x-user")?.to_str().ok()?.to_owned())
    };
    let options = ThrottlerOptions::new([Throttler::new(1, MINUTE)])
        .tracker(user)
        .storage(store.clone());
    let app = application(options).await;
    let call = async |path: &str, name: &str| {
        let sent = request(&app).get(path).header("x-user", name).send().await;
        sent.unwrap().status.as_u16()
    };
    assert_eq!(call("/api/a", "ann").await, 200);
    assert_eq!(call("/api/a", "ann").await, 429);
    // Another route and another user.
    assert_eq!(call("/api/b", "ann").await, 200);
    assert_eq!(call("/api/a", "bob").await, 200);
    let keys: Vec<String> = store.take().into_iter().map(|hit| hit.0).collect();
    assert_eq!(keys[0], keys[1]);
    assert_ne!(keys[0], keys[2]);
    assert_ne!(keys[0], keys[3]);
    // SHA-256 of "pravel_throttler::tests::Api\0a\0default\0t:ann", computed with `shasum -a 256`.
    assert_eq!(
        keys[0],
        "5cddd29cbfc7ae3490396c5f1b2a9ef3919032c968d6a0f363dc8ea3e8171b89"
    );
}

/// The limits of [`Versions`]: one request a minute.
pub struct OneAMinute;

impl ModuleOptions for OneAMinute {
    type Options = ThrottlerOptions;
    type Imports = ();

    /// Returns the options.
    async fn create((): ()) -> Result<ThrottlerOptions> {
        Ok(ThrottlerOptions::new([Throttler::new(1, MINUTE)]))
    }
}

/// The first version of a controller.
mod v1 {
    use super::*;

    /// Shares its short name with the controller of the second version.
    #[controller("reports", version = "1")]
    #[use_guards(ThrottlerGuard<OneAMinute>)]
    impl ReportsController {
        fn constructor();

        /// Answers.
        #[get]
        fn list() -> &'static str {
            "one"
        }
    }
}

/// The second version of a controller.
mod v2 {
    use super::*;

    /// Shares its short name with the controller of the first version.
    #[controller("reports", version = "2")]
    #[use_guards(ThrottlerGuard<OneAMinute>)]
    impl ReportsController {
        fn constructor();

        /// Answers.
        #[get]
        fn list() -> &'static str {
            "two"
        }
    }
}

/// An application with two controllers of one short name.
#[module(
    imports = [ThrottlerModule<OneAMinute>],
    controllers = [v1::ReportsController, v2::ReportsController],
)]
struct Versions;

/// TH-5: controllers of one short name in different modules count separately.
#[tokio::test(start_paused = true)]
async fn th5_controllers_of_one_name_count_apart() {
    let mut app = Factory::create::<Versions>().await.unwrap();
    app.enable_versioning(pravel::VersioningOptions::header("x-api-version"));
    app.init().await.unwrap();
    for (version, status) in [("1", 200), ("2", 200), ("1", 429), ("2", 429)] {
        let sent = request(&app)
            .get("/reports")
            .header("x-api-version", version)
            .send()
            .await;
        assert_eq!(sent.unwrap().status.as_u16(), status, "version {version}");
    }
}

/// TH-5: a tracker text and an address are told apart, and without a text the address counts.
#[test]
fn th5_a_text_is_not_an_address() {
    let store = Recording::default();
    let tracker = |ctx: &ExecutionContext| {
        let headers = ctx.switch_to_http().ok()?.get_request().headers();
        Some(headers.get("x-user")?.to_str().ok()?.to_owned())
    };
    let options = ThrottlerOptions::new([Throttler::new(1, MINUTE)])
        .tracker(tracker)
        .storage(store.clone());
    let guard = ThrottlerGuard::new(service(options));
    let named = context(http_host("10.0.0.9", &[("x-user", "10.0.0.1")]));
    assert!(block_on(guard.can_activate(&named)).unwrap());
    let address = context(http_host("10.0.0.1", &[]));
    assert!(block_on(guard.can_activate(&address)).unwrap());
    let keys: Vec<String> = store.take().into_iter().map(|hit| hit.0).collect();
    assert_ne!(keys[0], keys[1]);
}

// Counting in the store in memory, with paused time.

/// One step of a table: seconds to wait, then what the record of the next request says: hits, seconds to expire,
/// whether it is refused and seconds until the block ends.
type Step = (u64, u32, u64, bool, u64);

/// Counts requests of one client with a `ttl` of ten seconds and compares each record with the table.
async fn run_table(limit: u32, block: u64, table: &[Step]) {
    let store = MemoryStorage::new();
    for (step, &(wait, total_hits, expire, is_blocked, unblock)) in table.iter().enumerate() {
        advance(Duration::from_secs(wait)).await;
        let record = store.increment(hit("k", limit, 10, block)).await.unwrap();
        let expected = ThrottlerRecord {
            total_hits,
            time_to_expire: Duration::from_secs(expire),
            is_blocked,
            time_to_block_expire: Duration::from_secs(unblock),
        };
        assert_eq!(record, expected, "step {step}");
    }
}

/// Returns a hit with these numbers, the times in seconds.
fn hit(key: &str, limit: u32, ttl: u64, block: u64) -> ThrottlerHit<'_> {
    ThrottlerHit {
        key,
        throttler: "default",
        ttl: Duration::from_secs(ttl),
        limit,
        block_duration: Duration::from_secs(block),
    }
}

/// TH-10 and TH-12: with a block as long as `ttl`, each hit expires on its own, request `limit + 1` starts the block,
/// blocked requests are not counted, and after it the count starts again.
#[tokio::test(start_paused = true)]
async fn th10_block_as_long_as_ttl() {
    let table = [
        (0, 1, 10, false, 0),
        (4, 2, 6, false, 0),
        // The first hit is over after ten seconds, and a window starts again.
        (7, 2, 10, false, 0),
        (1, 3, 9, true, 10),
        (3, 2, 6, true, 7),
        (6, 1, 10, true, 1),
        (1, 1, 9, false, 0),
    ];
    run_table(2, 10, &table).await;
}

/// TH-10: a block longer than `ttl` outlasts hits and window.
#[tokio::test(start_paused = true)]
async fn th10_block_longer_than_ttl() {
    let table = [
        (0, 1, 10, false, 0),
        (0, 2, 10, true, 25),
        (10, 0, 10, true, 15),
        // The window of step 2 has passed too, so another one starts.
        (14, 0, 10, true, 1),
        (1, 1, 9, false, 0),
    ];
    run_table(1, 25, &table).await;
}

/// TH-10: a limit of zero refuses everything, also after its block.
#[tokio::test(start_paused = true)]
async fn th10_a_limit_of_zero_refuses() {
    run_table(0, 10, &[(0, 1, 10, true, 10), (10, 1, 10, true, 10)]).await;
    run_table(0, 0, &[(0, 0, 10, true, 10), (10, 0, 10, true, 10)]).await;
}

/// TH-11: without a block a request is refused while `limit` earlier ones count, is not stored, and waits until the
/// oldest expires.
#[tokio::test(start_paused = true)]
async fn th11_without_a_block_the_oldest_hit_makes_room() {
    let table = [
        (0, 1, 10, false, 0),
        (4, 2, 6, false, 0),
        (1, 2, 5, true, 5),
        (4, 2, 1, true, 1),
        (1, 2, 10, false, 0),
        (1, 2, 9, true, 3),
    ];
    run_table(2, 0, &table).await;
}

/// TH-12 and TH-15: a `ttl` that the clock cannot add does not panic.
#[tokio::test(start_paused = true)]
async fn th12_a_huge_ttl_does_not_overflow() {
    let store = MemoryStorage::new();
    let huge = ThrottlerHit {
        ttl: Duration::MAX,
        block_duration: Duration::MAX,
        ..hit("k", 1, 0, 0)
    };
    assert!(!store.increment(huge).await.unwrap().is_blocked);
    assert!(store.increment(huge).await.unwrap().is_blocked);
}

/// TH-13: a million keys stay under the bound, and a key in use survives them, its block too.
#[tokio::test(start_paused = true)]
async fn th13_many_keys_stay_under_the_bound() {
    capture_log();
    let store = MemoryStorage::with_max_entries(NonZeroUsize::new(10_000).unwrap());
    assert!(
        !store
            .increment(hit("mine", 1, 60, 60))
            .await
            .unwrap()
            .is_blocked
    );
    assert!(
        store
            .increment(hit("mine", 1, 60, 60))
            .await
            .unwrap()
            .is_blocked
    );
    for number in 0..1_000_000_u32 {
        let key = number.to_string();
        store.increment(hit(&key, 1, 60, 60)).await.unwrap();
        if number % 1_000 == 0 {
            let mine = store.increment(hit("mine", 1, 60, 60)).await.unwrap();
            assert!(mine.is_blocked, "forgotten after {number} keys");
            assert!(store.entries() <= 10_002, "{}", store.entries());
        }
    }
    // TH-14: live counts were dropped, which is reported once a minute.
    assert_eq!(logged("forgot counts"), 1);
    advance(MINUTE).await;
    for number in 0..10_000_u32 {
        let key = format!("later{number}");
        store.increment(hit(&key, 1, 60, 60)).await.unwrap();
    }
    assert_eq!(logged("forgot counts"), 2);
}

/// TH-13: the bound can be passed by the entries of one key only, at most `limit + 1`.
#[tokio::test(start_paused = true)]
async fn th13_one_key_may_pass_the_bound() {
    let store = MemoryStorage::with_max_entries(NonZeroUsize::new(10).unwrap());
    for _ in 0..100 {
        store.increment(hit("k", 30, 60, 60)).await.unwrap();
    }
    assert_eq!(store.entries(), 32);
    let tiny = MemoryStorage::with_max_entries(NonZeroUsize::MIN);
    assert!(
        !tiny
            .increment(hit("k", 1, 60, 60))
            .await
            .unwrap()
            .is_blocked
    );
    assert!(
        tiny.increment(hit("k", 1, 60, 60))
            .await
            .unwrap()
            .is_blocked
    );
}

/// TH-13: idle entries go after the longest `ttl` seen, and dropping dead ones is not reported.
#[tokio::test(start_paused = true)]
async fn th13_idle_entries_are_dropped() {
    capture_log();
    let store = MemoryStorage::new();
    for number in 0..100_u32 {
        let key = number.to_string();
        store.increment(hit(&key, 5, 10, 30)).await.unwrap();
    }
    for _ in 0..2 {
        advance(30 * SECOND).await;
        store.increment(hit("other", 5, 10, 30)).await.unwrap();
    }
    assert!(store.entries() <= 3, "{}", store.entries());
    assert_eq!(logged("forgot counts"), 0);
}

/// TH-13: an exchange by age loses nothing that still counts.
#[tokio::test(start_paused = true)]
async fn th13_an_exchange_by_age_keeps_live_counts() {
    let store = MemoryStorage::new();
    let other = hit("other", 9, 10, 10);
    store.increment(other).await.unwrap();
    advance(9 * SECOND).await;
    store.increment(hit("k", 1, 10, 10)).await.unwrap();
    advance(2 * SECOND).await;
    store.increment(other).await.unwrap();
    assert!(
        store
            .increment(hit("k", 1, 10, 10))
            .await
            .unwrap()
            .is_blocked
    );
}

/// TH-15: concurrent requests of one client on several threads let exactly `limit` through.
#[test]
fn th15_concurrent_requests_cannot_pass_the_limit() {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .build()
        .unwrap();
    for block in [0, 60] {
        let store = Arc::new(MemoryStorage::new());
        let allowed = runtime.block_on(async {
            let tasks: Vec<_> = (0..2_000)
                .map(|_| {
                    let store = store.clone();
                    tokio::spawn(async move { store.increment(hit("k", 100, 600, block)).await })
                })
                .collect();
            let mut allowed = 0;
            for task in tasks {
                allowed += u32::from(!task.await.unwrap().unwrap().is_blocked);
            }
            allowed
        });
        assert_eq!(allowed, 100);
    }
}

// Responses.

/// TH-20: an allowed request has the headers of each limit in whole seconds rounded up, also when the handler fails
/// afterwards.
#[tokio::test(start_paused = true)]
async fn th20_headers_of_allowed_requests() {
    let app = application(ThrottlerOptions::new(two_limits())).await;
    let first = get(&app, "/api/a").await;
    assert_eq!(counts(&first, "-short"), "2/1/1");
    assert_eq!(counts(&first, ""), "3/2/60");
    advance(Duration::from_millis(500)).await;
    let second = get(&app, "/api/a").await;
    assert_eq!(counts(&second, "-short"), "2/0/1");
    assert_eq!(counts(&second, ""), "3/1/60");

    let missing = get(&app, "/api/missing").await;
    assert_eq!(missing.status, StatusCode::NOT_FOUND);
    assert_eq!(counts(&missing, ""), "3/2/60");
    assert_eq!(header(&missing, "retry-after"), "-");
}

/// TH-21: a refusal is a 429 with `Retry-After` and the message of NestJS.
#[tokio::test(start_paused = true)]
async fn th21_a_refusal_is_a_429() {
    let app = application(ThrottlerOptions::new([Throttler::new(1, MINUTE)])).await;
    get(&app, "/api/a").await;
    advance(Duration::from_millis(100)).await;
    let refused = get(&app, "/api/a").await;
    assert_eq!(refused.status, StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(header(&refused, "retry-after"), "60");
    assert_eq!(
        refused.json::<Value>().unwrap(),
        json!({ "statusCode": 429, "message": "ThrottlerException: Too Many Requests" })
    );
}

/// TH-21: `set_headers(false)` leaves all headers out, `Retry-After` too, and `error_message` replaces the text.
#[tokio::test(start_paused = true)]
async fn th21_headers_can_be_left_out_and_the_message_replaced() {
    let options = ThrottlerOptions::new([Throttler::new(1, MINUTE)])
        .set_headers(false)
        .error_message("slow down");
    let app = application(options).await;
    let first = get(&app, "/api/a").await;
    assert_eq!(counts(&first, ""), "-/-/-");
    let refused = get(&app, "/api/a").await;
    assert_eq!(refused.status, StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(header(&refused, "retry-after"), "-");
    assert_eq!(refused.json::<Value>().unwrap()["message"], "slow down");
}

/// A filter for refusals.
struct SlowDown;

impl ExceptionFilter for SlowDown {
    type Exception = ThrottlerException;

    /// Answers with the status and the message of the exception.
    async fn catch(&self, exception: &ThrottlerException, _host: &ArgumentsHost) -> Result<Reply> {
        let text = format!("{} {exception}", exception.get_status().as_u16());
        Ok(Reply::data(text).with_status(StatusCode::SERVICE_UNAVAILABLE))
    }
}

/// TH-20 and TH-21: a filter for `ThrottlerException` answers, and the headers stay.
#[tokio::test(start_paused = true)]
async fn th21_a_filter_catches_the_exception() {
    let options = ThrottlerOptions::new([Throttler::new(1, MINUTE)]);
    let app = application_with(options, |app| {
        app.use_global_filters(SlowDown);
    })
    .await;
    get(&app, "/api/a").await;
    let refused = get(&app, "/api/a").await;
    assert_eq!(refused.status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(refused.text(), "429 ThrottlerException: Too Many Requests");
    assert_eq!(header(&refused, "retry-after"), "60");
}

/// TH-22: a request that reaches no route is not limited.
#[tokio::test(start_paused = true)]
async fn th22_unknown_routes_are_not_limited() {
    let store = Recording::default();
    let options = ThrottlerOptions::new([Throttler::new(1, MINUTE)]).storage(store.clone());
    let app = application(options).await;
    for _ in 0..3 {
        assert_eq!(get(&app, "/nowhere").await.status, StatusCode::NOT_FOUND);
    }
    assert!(store.take().is_empty());
}

/// `skip_if` leaves a request alone.
#[tokio::test(start_paused = true)]
async fn th2_skip_if_leaves_requests_alone() {
    let options = ThrottlerOptions::new([Throttler::new(0, MINUTE)])
        .skip_if(|ctx| ctx.get_handler().name() == "a");
    let app = application(options).await;
    assert_eq!(get(&app, "/api/a").await.status, StatusCode::OK);
    assert_eq!(
        get(&app, "/api/b").await.status,
        StatusCode::TOO_MANY_REQUESTS
    );
}

// The client.

/// Returns the headers of a request with these `X-Forwarded-For` lines.
fn forwarded(lines: &[&[u8]]) -> HeaderMap {
    let mut headers = HeaderMap::new();
    for line in lines {
        headers.append("x-forwarded-for", HeaderValue::from_bytes(line).unwrap());
    }
    headers
}

/// TH-30 and TH-31: who the client is, for a peer, header lines and the trusted proxies `10.0.0.0/8` and `::1`.
#[test]
fn th31_the_client_is_read_from_the_right() {
    let trusted = ["10.0.0.0/8", "::1"].map(|text| parse_network(text).unwrap());
    let table: &[(&str, &[&[u8]], &str)] = &[
        // No trust: the header is what any client can send.
        ("203.0.113.7", &[b"1.1.1.1"], "203.0.113.7"),
        ("203.0.113.7", &[b"10.0.0.2"], "203.0.113.7"),
        ("::ffff:203.0.113.7", &[], "203.0.113.7"),
        // A trusted peer without a header is the client.
        ("10.0.0.1", &[], "10.0.0.1"),
        ("10.0.0.1", &[b""], "10.0.0.1"),
        // What the client wrote on the left never counts.
        ("10.0.0.1", &[b"6.6.6.6, 203.0.113.7"], "203.0.113.7"),
        ("10.0.0.1", &[b"10.9.9.9, 203.0.113.7"], "203.0.113.7"),
        // Two proxies, and two header lines.
        ("10.0.0.1", &[b"203.0.113.7, 10.0.0.2"], "203.0.113.7"),
        (
            "10.0.0.1",
            &[b"6.6.6.6", b"203.0.113.7", b"10.0.0.2"],
            "203.0.113.7",
        ),
        // All trusted: the leftmost.
        ("10.0.0.1", &[b"10.0.0.3, 10.0.0.2"], "10.0.0.3"),
        // An entry that is no address ends the reading at the last trusted hop.
        ("10.0.0.1", &[b"203.0.113.7, unknown, 10.0.0.2"], "10.0.0.2"),
        ("10.0.0.1", &[b"203.0.113.7, unknown"], "10.0.0.1"),
        ("10.0.0.1", &[b"203.0.113.7, 1.2.3.4 5.6.7.8"], "10.0.0.1"),
        // Bytes that are no text on the left do not hide the entry of the proxy.
        ("10.0.0.1", &[b"\xff\xfe, 203.0.113.7"], "203.0.113.7"),
        ("10.0.0.1", &[b"203.0.113.7, \xff"], "10.0.0.1"),
        // Empty entries are not entries.
        ("10.0.0.1", &[b"203.0.113.7,, 10.0.0.2,"], "203.0.113.7"),
        // Ports and brackets.
        ("10.0.0.1", &[b"203.0.113.7:80"], "203.0.113.7"),
        ("10.0.0.1", &[b"[2001:db8::7]:443"], "2001:db8::7"),
        ("10.0.0.1", &[b"[2001:db8::7]"], "2001:db8::7"),
        ("10.0.0.1", &[b"2001:db8::7"], "2001:db8::7"),
        // Mapped IPv4 is IPv4, as peer and as entry, also when it is a trusted one.
        ("::ffff:10.0.0.1", &[b"::ffff:203.0.113.7"], "203.0.113.7"),
        (
            "10.0.0.1",
            &[b"203.0.113.7, ::ffff:10.0.0.2"],
            "203.0.113.7",
        ),
        ("::1", &[b"203.0.113.7"], "203.0.113.7"),
    ];
    for (peer, lines, expected) in table {
        let peer: IpAddr = peer.parse().unwrap();
        let client = find_client(Some(peer), &forwarded(lines), &trusted);
        let expected: IpAddr = expected.parse().unwrap();
        assert_eq!(client.address, Some(expected), "{peer} {lines:?}");
    }
}

/// TH-32 and TH-34: an ignored header is told, and without an address there is no client.
#[test]
fn th34_without_a_peer_the_header_is_ignored() {
    let trusted = [parse_network("10.0.0.0/8").unwrap()];
    let headers = forwarded(&[b"203.0.113.7"]);
    let none = Client {
        address: None,
        ignored_header: false,
    };
    assert_eq!(find_client(None, &headers, &trusted), none);
    let peer = "203.0.113.9".parse().unwrap();
    assert!(find_client(Some(peer), &headers, &trusted).ignored_header);
    let proxy = "10.0.0.1".parse().unwrap();
    assert!(!find_client(Some(proxy), &headers, &trusted).ignored_header);
}

/// TH-30 and TH-33: `Forwarded` and `X-Real-IP` are not read.
#[test]
fn th33_other_headers_are_not_read() {
    let trusted = [parse_network("10.0.0.0/8").unwrap()];
    let mut headers = HeaderMap::new();
    headers.insert("forwarded", HeaderValue::from_static("for=203.0.113.7"));
    headers.insert("x-real-ip", HeaderValue::from_static("203.0.113.7"));
    let proxy: IpAddr = "10.0.0.1".parse().unwrap();
    assert_eq!(
        find_client(Some(proxy), &headers, &trusted).address,
        Some(proxy)
    );
}

/// The IPv6 prefix: addresses of one network are one client, IPv4 is kept whole.
#[test]
fn th31_ipv6_is_grouped_by_prefix() {
    let grouped = |address: &str, prefix| group(address.parse().unwrap(), prefix).to_string();
    assert_eq!(grouped("2001:db8:1:2:3:4:5:6", 64), "2001:db8:1:2::");
    assert_eq!(grouped("2001:db8:1:2ff::1", 56), "2001:db8:1:200::");
    assert_eq!(grouped("2001:db8::1", 128), "2001:db8::1");
    assert_eq!(grouped("ffff::1", 1), "8000::");
    assert_eq!(grouped("203.0.113.7", 8), "203.0.113.7");

    // Through the guard: one /64 shares a count, the next does not.
    let guard = ThrottlerGuard::new(service(ThrottlerOptions::new([Throttler::new(1, MINUTE)])));
    let allowed = |peer: &str| {
        let ctx = context(http_host(peer, &[]));
        block_on(guard.can_activate(&ctx)).is_ok()
    };
    assert!(allowed("2001:db8:0:1::1"));
    assert!(!allowed("2001:db8:0:1:ffff::2"));
    assert!(allowed("2001:db8:0:2::1"));
}

/// TH-30 and TH-31 through the guard: without a trusted proxy a client cannot get new counts by naming itself, and
/// TH-32: that is reported once.
#[test]
fn th32_a_spoofed_header_gets_no_new_count() {
    capture_log();
    let store = Recording::default();
    let options = ThrottlerOptions::new([Throttler::new(1, MINUTE)]).storage(store.clone());
    let guard = ThrottlerGuard::new(service(options));
    for number in 0..100 {
        let spoofed = format!("198.51.100.{number}");
        let ctx = context(http_host("203.0.113.7", &[("x-forwarded-for", &spoofed)]));
        assert_eq!(block_on(guard.can_activate(&ctx)).is_ok(), number == 0);
    }
    let mut keys: Vec<String> = store.take().into_iter().map(|hit| hit.0).collect();
    keys.dedup();
    assert_eq!(keys.len(), 1);
    assert_eq!(logged("not a trusted proxy"), 1);
    assert_eq!(logged("203.0.113.7") + logged("198.51.100."), 0);
}

/// TH-34: requests without an address share one count.
#[tokio::test(start_paused = true)]
async fn th34_calls_without_an_address_share_a_count() {
    let app = application(ThrottlerOptions::new([Throttler::new(1, MINUTE)])).await;
    assert_eq!(get(&app, "/api/a").await.status, StatusCode::OK);
    let other = request(&app)
        .get("/api/a")
        .header("x-forwarded-for", "203.0.113.7")
        .send()
        .await
        .unwrap();
    assert_eq!(other.status, StatusCode::TOO_MANY_REQUESTS);
}

// Contexts built by hand.

/// Returns an HTTP host with a peer and headers.
fn http_host(peer: &str, headers: &[(&str, &str)]) -> ArgumentsHost {
    let mut map = HeaderMap::new();
    for (name, value) in headers {
        map.append(
            pravel::HeaderName::try_from(*name).unwrap(),
            HeaderValue::from_str(value).unwrap(),
        );
    }
    let host = ArgumentsHost::http(HttpRequest::new(
        pravel::Method::GET,
        pravel::Uri::from_static("/"),
        map,
        Vec::new(),
        pravel::Body::empty(),
        1024,
    ));
    host.set_extension(SocketAddr::new(peer.parse().unwrap(), 1234));
    host
}

/// Returns the context of a route with this handler name and metadata.
fn context_with(
    host: ArgumentsHost,
    handler: &'static str,
    metadata: Metadata,
) -> ExecutionContext {
    ExecutionContext::new(
        host,
        Arc::new(HandlerInfo::new(handler, metadata)),
        Arc::new(ClassInfo::new("Class", Metadata::new())),
    )
}

/// Returns the context of a route.
fn context(host: ArgumentsHost) -> ExecutionContext {
    context_with(host, "handler", Metadata::new())
}

/// Runs a future to its end on a runtime of its own.
fn block_on<F: Future>(future: F) -> F::Output {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    runtime.block_on(future)
}

// Messages.

/// Returns a message context.
fn rpc_context() -> ExecutionContext {
    context(ArgumentsHost::rpc(RpcMessage::new("sum", Value::Null)))
}

/// TH-41: a message is limited only when the tracker returns a text, and a refusal is an `RpcException`.
#[test]
fn th41_messages_need_a_tracker() {
    let store = Recording::default();
    let options = ThrottlerOptions::new([Throttler::new(0, MINUTE)]).storage(store.clone());
    let unlimited = ThrottlerGuard::new(service(options));
    assert!(block_on(unlimited.can_activate(&rpc_context())).unwrap());
    assert!(store.take().is_empty());

    let options = ThrottlerOptions::new([Throttler::new(1, MINUTE)])
        .tracker(|ctx| (ctx.get_type() == ContextType::Rpc).then(|| "billing".to_owned()));
    let limited = ThrottlerGuard::new(service(options));
    assert!(block_on(limited.can_activate(&rpc_context())).unwrap());
    let error = block_on(limited.can_activate(&rpc_context())).unwrap_err();
    let rpc = error.downcast_ref::<RpcException>().unwrap();
    let message = format!("{:?}", rpc.get_error());
    assert!(message.contains("ThrottlerException: Too Many Requests"));
}

/// TH-42: an error of the store is a 500.
#[tokio::test(start_paused = true)]
async fn th42_a_failing_store_is_a_500() {
    let options = ThrottlerOptions::new([Throttler::new(1, MINUTE)]).storage(Down);
    let app = application(options).await;
    let response = get(&app, "/api/a").await;
    assert_eq!(response.status, StatusCode::INTERNAL_SERVER_ERROR);
    assert!(!response.text().contains("down"));
}

// Sockets.

/// Serves the application on a free port and returns the address.
async fn serve(app: App<AppModule, AxumAdapter>) -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    tokio::spawn(app.listen(listener));
    address
}

/// Sends a request over a new connection and returns the whole response.
async fn over_socket(address: SocketAddr, forwarded_for: &str) -> String {
    let mut stream = TcpStream::connect(address).await.unwrap();
    let request = format!(
        "GET /api/a HTTP/1.1\r\nhost: test\r\nconnection: close\r\nx-forwarded-for: {forwarded_for}\r\n\r\n"
    );
    stream.write_all(request.as_bytes()).await.unwrap();
    let mut response = String::new();
    let read = stream.read_to_string(&mut response);
    timeout(PATIENCE, read).await.unwrap().unwrap();
    response
}

/// TH-30 and TH-31 over a socket: the peer of the connection counts, and its header only when it is trusted.
#[tokio::test]
async fn th30_the_peer_of_a_socket_is_the_client() {
    for (proxies, second) in [(&[][..], "429"), (&["127.0.0.1"][..], "200")] {
        let options = ThrottlerOptions::new([Throttler::new(1, MINUTE)])
            .trusted_proxies(proxies.iter().copied());
        let address = serve(application(options).await).await;
        let first = over_socket(address, "203.0.113.1").await;
        assert!(first.starts_with("HTTP/1.1 200"), "{first}");
        let next = over_socket(address, "203.0.113.2").await;
        assert!(next.starts_with(&format!("HTTP/1.1 {second}")), "{next}");
    }
}

// A gateway.

/// The limits of the gateway: one event a minute, behind a proxy on this machine.
struct SocketLimits;

impl ModuleOptions for SocketLimits {
    type Options = ThrottlerOptions;
    type Imports = ();

    /// Returns the options.
    async fn create((): ()) -> Result<ThrottlerOptions> {
        Ok(ThrottlerOptions::new([Throttler::new(1, MINUTE)]).trusted_proxies(["127.0.0.1"]))
    }
}

/// Told when the disconnect handler has run.
static LEFT: Notify = Notify::const_new();

/// Root module and gateway, with the guard registered without macros.
struct Chat {
    server: Arc<WsServer>,
    throttlers: Arc<ThrottlerService<SocketLimits>>,
}

impl Module for Chat {
    type Imports = (Arc<WebSocketModule>, Arc<ThrottlerModule<SocketLimits>>);

    /// Takes the server and the service of the throttler.
    async fn create((sockets, throttling): Self::Imports) -> Result<Self> {
        Ok(Self {
            server: sockets.get(),
            throttlers: throttling.get(),
        })
    }

    /// Declares the gateway and the global guard.
    fn configure(self: &Arc<Self>, module: &mut ModuleBuilder) {
        module.app_guard(ThrottlerGuard::new(self.throttlers.clone()));
        module.controller(self, ());
    }
}

impl Export<WsServer> for Chat {
    /// Exports the server, so that the adapter can be attached.
    fn export(&self) -> Arc<WsServer> {
        self.server.clone()
    }
}

impl Controller for Chat {
    type Injectables = ();

    /// Declares an event, a connect hook and a disconnect hook that is over its limit from the start.
    fn routes((): ()) -> ControllerBuilder<Self> {
        ControllerBuilder::new("")
            .route(subscribe_message("echo").handler(Self::echo))
            .route(on_connection().handler(Self::joined))
            .route(
                on_disconnect()
                    .apply(throttle(0, MINUTE))
                    .handler(Self::left),
            )
    }
}

impl Chat {
    /// Answers.
    async fn echo(self: Arc<Self>) -> Result<&'static str> {
        Ok("ok")
    }

    /// Accepts the client.
    async fn joined(self: Arc<Self>) -> Result<()> {
        Ok(())
    }

    /// Tells the test that it ran.
    async fn left(self: Arc<Self>) -> Result<()> {
        LEFT.notify_one();
        Ok(())
    }
}

/// Opens a WebSocket as a proxy would for this client.
async fn upgrade(address: SocketAddr, forwarded_for: &str) -> TcpStream {
    let mut stream = TcpStream::connect(address).await.unwrap();
    let request = format!(
        "GET /ws HTTP/1.1\r\nhost: test\r\nconnection: upgrade\r\nupgrade: websocket\r\n\
         sec-websocket-version: 13\r\nsec-websocket-key: dGhlIHNhbXBsZSBub25jZQ==\r\n\
         x-forwarded-for: {forwarded_for}\r\n\r\n"
    );
    stream.write_all(request.as_bytes()).await.unwrap();
    let mut head = Vec::new();
    while !head.ends_with(b"\r\n\r\n") {
        head.push(timeout(PATIENCE, stream.read_u8()).await.unwrap().unwrap());
    }
    assert!(head.starts_with(b"HTTP/1.1 101"));
    stream
}

/// Sends a short text frame, masked with zeros.
async fn send_text(stream: &mut TcpStream, text: &str) {
    let length = u8::try_from(text.len()).unwrap();
    assert!(length < 126);
    let mut frame = vec![0x81, 0x80 | length, 0, 0, 0, 0];
    frame.extend_from_slice(text.as_bytes());
    stream.write_all(&frame).await.unwrap();
}

/// Returns the next text frame as JSON.
async fn next_text(stream: &mut TcpStream) -> Value {
    let read = async {
        loop {
            let kind = stream.read_u8().await.unwrap() & 0x0f;
            let mut length = usize::from(stream.read_u8().await.unwrap());
            if length == 126 {
                length = usize::from(stream.read_u16().await.unwrap());
            }
            let mut payload = vec![0; length];
            stream.read_exact(&mut payload).await.unwrap();
            if kind == 1 {
                return serde_json::from_slice(&payload).unwrap();
            }
        }
    };
    timeout(PATIENCE, read).await.unwrap()
}

/// TH-40 over a socket: events and connects are limited by the client of the handshake, a refusal is a
/// `WsException`, and the disconnect handler runs although it is over its limit.
#[tokio::test]
async fn th40_gateways_are_limited_by_the_handshake() {
    let mut app = Factory::create::<Chat>().await.unwrap();
    let server = app.get::<WsServer>();
    WsAdapter::new("/ws")
        .inherit_app_config(true)
        .attach(&mut app, server)
        .unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    tokio::spawn(app.listen(listener));

    let echo = json!({ "event": "echo" }).to_string();
    let refusal = "ThrottlerException: Too Many Requests";
    let mut first = upgrade(address, "203.0.113.1").await;
    send_text(&mut first, &echo).await;
    assert_eq!(next_text(&mut first).await, json!("ok"));
    send_text(&mut first, &echo).await;
    let refused = next_text(&mut first).await;
    assert_eq!(refused["event"], "exception");
    assert_eq!(refused["data"]["message"], refusal);

    // Another client behind the same proxy has its own count.
    let mut other = upgrade(address, "203.0.113.2").await;
    send_text(&mut other, &echo).await;
    assert_eq!(next_text(&mut other).await, json!("ok"));

    // The first client has connected once already.
    let mut again = upgrade(address, "203.0.113.1").await;
    assert_eq!(next_text(&mut again).await["data"]["message"], refusal);

    drop(first);
    timeout(PATIENCE, LEFT.notified()).await.unwrap();
}

// Errors at startup.

/// Returns the text of the error that creating a service with these options gives.
fn config_error(options: ThrottlerOptions) -> String {
    let error = ThrottlerService::<Limits>::new(Arc::new(options))
        .err()
        .unwrap();
    assert!(error.downcast_ref::<ThrottlerConfigError>().is_some());
    error.to_string()
}

/// TH-X1 to TH-X7: every text of the errors at startup.
#[test]
fn th_x_texts_of_the_options() {
    let one = || ThrottlerOptions::new([Throttler::new(1, SECOND)]);
    let named = |name| ThrottlerOptions::new([Throttler::named(name, 1, SECOND)]);
    assert_eq!(
        config_error(ThrottlerOptions::new([])),
        "no limit is given. Add a `Throttler`"
    );
    let twice = [
        Throttler::named("short", 1, SECOND),
        Throttler::named("short", 2, MINUTE),
    ];
    assert_eq!(
        config_error(ThrottlerOptions::new(twice)),
        "two limits are called `short`. Give each `Throttler` its own name"
    );
    let cases = [
        Throttler::named("Short", 1, SECOND),
        Throttler::named("short", 2, MINUTE),
    ];
    assert!(config_error(ThrottlerOptions::new(cases)).starts_with("two limits"));
    assert_eq!(
        config_error(named("too fast")),
        "`too fast` cannot be part of a header name. Use letters, digits and `-`"
    );
    assert!(config_error(named("")).contains("header name"));
    assert!(config_error(named("a_b")).contains("header name"));
    assert_eq!(
        config_error(ThrottlerOptions::new([Throttler::named(
            "short",
            1,
            Duration::ZERO
        )])),
        "the `ttl` of `short` is zero"
    );
    for bad in ["10.0.0.0/33", "proxy", ""] {
        assert_eq!(
            config_error(one().trusted_proxies([bad])),
            format!("`{bad}` is not an address or a network, such as `10.0.0.0/8`")
        );
    }
    for all in ["0.0.0.0/0", "::/0", "::ffff:0.0.0.0/96", "10.0.0.0/0"] {
        assert_eq!(
            config_error(one().trusted_proxies([all])),
            format!(
                "`{all}` trusts every client to name its own address. List the addresses of the proxies"
            )
        );
    }
    for length in [0, 129] {
        assert_eq!(
            config_error(one().ipv6_subnet_prefix(length)),
            "the IPv6 prefix is 1 to 128 bits long"
        );
    }
}

/// Options that cannot be used.
struct Unusable;

impl ModuleOptions for Unusable {
    type Options = ThrottlerOptions;
    type Imports = ();

    /// Returns options without a limit.
    async fn create((): ()) -> Result<ThrottlerOptions> {
        Ok(ThrottlerOptions::new([]))
    }
}

/// A module whose limits cannot be used.
#[module(imports = [ThrottlerModule<Unusable>])]
struct UnusableModule;

/// TH-X1: an error at startup names the module.
#[tokio::test]
async fn th_x1_startup_fails_and_names_the_module() {
    let error = Factory::create::<UnusableModule>().await.err().unwrap();
    let text = error.to_string();
    assert!(text.contains("ThrottlerModule<Unusable>"), "{text}");
    assert!(text.contains("no limit is given"), "{text}");
}
