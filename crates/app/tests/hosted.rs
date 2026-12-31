//! Linking a library to a subscription on a hosted site, and making a linked library anew through
//! its site, on testkit's server and a site in memory that speaks the device flow.

use std::ops::Deref;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use fongo_sync_app::{
    BoxError, Config, CredentialStore, Grant, HostedSite, IDENTITY_FILE, Identity, IdentityFile,
    Keychain, KeychainError, Library, Link, LinkPolled, LinkSeen, LinkStage, LinkStarted,
    MembershipError, MemoryKeychain, NEXT_IDENTITY_FILE, Peeked, Purpose, Registration, Remake,
    SiteApi, SyncError,
};
use fongo_sync_client::protocol::LibraryId;
use fongo_sync_client::protocol::api::{ErrorBody, ErrorCode, LibraryStatus};
use fongo_sync_client::sqlite::{Collection, Registry};
use fongo_sync_client::{
    Credentials, Method, Request, Response, Standing, Transport, TransportError,
};
use fongo_sync_testkit::{Endpoint, TestServer};
use serde_json::json;
use sqlx::sqlite::SqliteConnectOptions;
use sqlx::{ConnectOptions, Connection};
use zeroize::Zeroizing;

const SCHEMA: &str = "CREATE TABLE books (id INTEGER PRIMARY KEY, title TEXT)";
const SERVER: &str = "https://sync.example.org";
const SITE: &str = "https://site.example.org";
const GRANT_TYPE: &str = "library_grant";
/// A token the server takes that the site never gives.
const TOKEN: &str = "a-token-from-the-operator";

fn api() -> SiteApi {
    SiteApi {
        start: "/link/start".into(),
        poll: "/link/poll".into(),
        entitlement: "/link/entitlement".into(),
        grant_type: GRANT_TYPE.into(),
    }
}

fn registry() -> Registry {
    Registry::new(vec![
        Collection::minted("books", "books", "id").field("title"),
    ])
    .unwrap()
}

fn scratch(name: &str) -> PathBuf {
    static CALLS: AtomicUsize = AtomicUsize::new(0);
    let call = CALLS.fetch_add(1, Ordering::Relaxed);
    let dir = Path::new(env!("CARGO_TARGET_TMPDIR"))
        .join(format!("hosted-{name}-{}-{call}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn options(path: &Path) -> SqliteConnectOptions {
    SqliteConnectOptions::new()
        .filename(path)
        .create_if_missing(true)
        .foreign_keys(true)
}

/// testkit's server, made to refuse every request naming a deleted library, as a server does, or
/// to be out of reach.
#[derive(Default)]
struct Server {
    inner: TestServer,
    deleted: Mutex<Vec<LibraryId>>,
    down: AtomicBool,
}

impl Server {
    fn delete(&self, library: LibraryId) {
        self.deleted.lock().unwrap().push(library);
    }

    fn down(&self, down: bool) {
        self.down.store(down, Ordering::SeqCst);
    }
}

impl Deref for Server {
    type Target = TestServer;

    fn deref(&self) -> &TestServer {
        &self.inner
    }
}

impl Transport for Server {
    async fn send(&self, request: Request) -> Result<Response, TransportError> {
        if self.down.load(Ordering::SeqCst) {
            return Err(TransportError::new("the server cannot be reached"));
        }
        let endpoint = Endpoint::of(&request);
        let names = |library: &LibraryId| {
            if endpoint == Endpoint::Create {
                let body: serde_json::Value = serde_json::from_slice(&request.body).unwrap();
                body["library"] == serde_json::to_value(library).unwrap()
            } else {
                request
                    .target
                    .to_ascii_lowercase()
                    .contains(&library.to_hex())
            }
        };
        if self.deleted.lock().unwrap().iter().any(names) {
            return Ok(Response {
                status: ErrorCode::LibraryDeleted.status(),
                headers: vec![("content-type".into(), "application/json".into())],
                body: serde_json::to_vec(&ErrorBody::new(ErrorCode::LibraryDeleted)).unwrap(),
            });
        }
        self.inner.send(request).await
    }
}

/// The site's three endpoints.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Step {
    Start,
    Poll,
    Entitlement,
}

/// Where the user left a code.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Answer {
    Waiting,
    Approved,
    Denied,
    Expired,
    /// Approved, and its grant given.
    Given,
}

struct Code {
    device_code: String,
    library: LibraryId,
    answer: Answer,
}

struct Grantee {
    grant: String,
    library: LibraryId,
    revoked: bool,
}

struct SiteState {
    started: Vec<(LibraryId, String)>,
    codes: Vec<Code>,
    grants: Vec<Grantee>,
    refusals: Vec<(Step, u16, Option<&'static str>, Option<u128>)>,
    slow_downs: usize,
    lose: Option<Step>,
    /// The next answer of this step is for another library, or another site.
    astray: Option<Step>,
    asked: Vec<(Step, Instant)>,
    interval: u64,
    expires_in: u64,
    secrets: Vec<String>,
}

/// A hosted site in memory, which gives tokens `server` takes.
struct Site {
    state: Mutex<SiteState>,
    server: Arc<Server>,
}

impl Site {
    fn with<R>(&self, f: impl FnOnce(&mut SiteState) -> R) -> R {
        f(&mut self.state.lock().unwrap())
    }

    fn answer_waiting(&self, answer: Answer) {
        self.with(|s| {
            for code in &mut s.codes {
                if code.answer == Answer::Waiting {
                    code.answer = answer;
                }
            }
        });
    }

    /// The user confirms every code waiting.
    fn approve(&self) {
        self.answer_waiting(Answer::Approved);
    }

    fn deny(&self) {
        self.answer_waiting(Answer::Denied);
    }

    fn expire(&self) {
        self.answer_waiting(Answer::Expired);
    }

    /// The user undoes every link on the site.
    fn revoke(&self) {
        self.with(|s| {
            for grantee in &mut s.grants {
                grantee.revoked = true;
            }
        });
    }

    /// The next request to `step` is refused so.
    fn refuse(
        &self,
        step: Step,
        status: u16,
        code: Option<&'static str>,
        retry_after: Option<u128>,
    ) {
        self.with(|s| s.refusals.push((step, status, code, retry_after)));
    }

    fn slow_down(&self, polls: usize) {
        self.with(|s| s.slow_downs = polls);
    }

    /// The site acts on the next request to `step`, and its answer is lost.
    fn lose(&self, step: Step) {
        self.with(|s| s.lose = Some(step));
    }

    fn astray(&self, step: Step) {
        self.with(|s| s.astray = Some(step));
    }

    fn pace(&self, interval: u64, expires_in: u64) {
        self.with(|s| (s.interval, s.expires_in) = (interval, expires_in));
    }

    /// The libraries links were started for, in order.
    fn started(&self) -> Vec<LibraryId> {
        self.with(|s| s.started.iter().map(|(library, _)| *library).collect())
    }

    fn labels(&self) -> Vec<String> {
        self.with(|s| s.started.iter().map(|(_, label)| label.clone()).collect())
    }

    fn count(&self, step: Step) -> usize {
        self.times(step).len()
    }

    fn times(&self, step: Step) -> Vec<Instant> {
        self.with(|s| {
            s.asked
                .iter()
                .filter(|(asked, _)| *asked == step)
                .map(|(_, at)| *at)
                .collect()
        })
    }

    /// Every polling code, grant and token the site gave.
    fn secrets(&self) -> Vec<String> {
        self.with(|s| s.secrets.clone())
    }

    /// A token for any library, as the site gives one to a grant.
    fn mint(&self) -> String {
        let token = self.with(|s| {
            let token = format!("token-{}-used-at-once", s.secrets.len());
            s.secrets.push(token.clone());
            token
        });
        self.server.require_entitlement(&token);
        token
    }

    fn answer(&self, step: Step, request: &Request) -> Response {
        assert_eq!(request.method, Method::Post);
        let mut s = self.state.lock().unwrap();
        s.asked.push((step, Instant::now()));
        if let Some(at) = s.refusals.iter().position(|r| r.0 == step) {
            let (_, status, code, retry_after) = s.refusals.remove(at);
            return refusal(status, code, retry_after);
        }
        let astray = s.astray.take_if(|astray| *astray == step).is_some();
        let body: serde_json::Value = match request.body.is_empty() {
            true => serde_json::Value::Null,
            false => serde_json::from_slice(&request.body).unwrap(),
        };
        match step {
            Step::Start => {
                let library = LibraryId::from_hex(body["library_id"].as_str().unwrap()).unwrap();
                s.started
                    .push((library, body["label"].as_str().unwrap().to_owned()));
                let n = s.codes.len();
                let device_code = format!("device-code-{n}-held-in-memory");
                s.secrets.push(device_code.clone());
                s.codes.push(Code {
                    device_code: device_code.clone(),
                    library,
                    answer: Answer::Waiting,
                });
                let origin = if astray {
                    "https://site.example.org.elsewhere.example"
                } else {
                    SITE
                };
                ok(json!({
                    "device_code": device_code,
                    "user_code": format!("BCDF-{n:04}"),
                    "verification_uri": format!("{origin}/link"),
                    "expires_in": s.expires_in,
                    "interval": s.interval,
                }))
            }
            Step::Poll => {
                let device_code = body["device_code"].as_str().unwrap();
                let Some(at) = s.codes.iter().position(|c| c.device_code == device_code) else {
                    return refusal(400, Some("invalid_grant"), None);
                };
                if s.slow_downs > 0 && s.codes[at].answer == Answer::Waiting {
                    s.slow_downs -= 1;
                    return refusal(400, Some("slow_down"), None);
                }
                match s.codes[at].answer {
                    Answer::Waiting => refusal(400, Some("authorization_pending"), None),
                    Answer::Denied => refusal(400, Some("access_denied"), None),
                    Answer::Expired => refusal(400, Some("expired_token"), None),
                    Answer::Given => refusal(400, Some("invalid_grant"), None),
                    Answer::Approved => {
                        s.codes[at].answer = Answer::Given;
                        let library = s.codes[at].library;
                        let grant = format!("grant-{}-kept-by-the-device", s.grants.len());
                        s.secrets.push(grant.clone());
                        s.grants.push(Grantee {
                            grant: grant.clone(),
                            library,
                            revoked: false,
                        });
                        let library = if astray { LibraryId([7; 16]) } else { library };
                        ok(json!({
                            "grant": grant,
                            "library_id": library.to_hex(),
                            "token_type": GRANT_TYPE,
                        }))
                    }
                }
            }
            Step::Entitlement => {
                let grant = request
                    .headers
                    .iter()
                    .find(|(name, _)| *name == "authorization")
                    .and_then(|(_, value)| value.strip_prefix("Bearer "));
                let Some(library) = grant.and_then(|grant| {
                    s.grants
                        .iter()
                        .find(|g| g.grant == grant && !g.revoked)
                        .map(|g| g.library)
                }) else {
                    return refusal(401, Some("invalid_token"), None);
                };
                drop(s);
                let token = self.mint();
                let library = if astray { LibraryId([7; 16]) } else { library };
                ok(json!({ "token": token, "library_id": library.to_hex() }))
            }
        }
    }
}

fn ok(body: serde_json::Value) -> Response {
    Response {
        status: 200,
        headers: vec![("content-type".into(), "application/json".into())],
        body: serde_json::to_vec(&body).unwrap(),
    }
}

fn refusal(status: u16, code: Option<&str>, retry_after: Option<u128>) -> Response {
    let mut headers = vec![("content-type".into(), "application/json".into())];
    if let Some(seconds) = retry_after {
        headers.push(("Retry-After".into(), seconds.to_string()));
    }
    Response {
        status,
        headers,
        body: code.map_or_else(Vec::new, |code| {
            serde_json::to_vec(&json!({ "error": code })).unwrap()
        }),
    }
}

/// The way to the site.
struct Reach(Arc<Site>);

impl Transport for Reach {
    async fn send(&self, request: Request) -> Result<Response, TransportError> {
        let step = match request.target.as_str() {
            "/link/start" => Step::Start,
            "/link/poll" => Step::Poll,
            "/link/entitlement" => Step::Entitlement,
            other => panic!("not one of the site's endpoints: {other}"),
        };
        let response = self.0.answer(step, &request);
        if self
            .0
            .with(|s| s.lose.take_if(|lost| *lost == step).is_some())
        {
            return Err(TransportError::new("the answer was lost"));
        }
        Ok(response)
    }
}

/// A server that creates libraries only with a token, and the site that gives them.
struct Hosting {
    server: Arc<Server>,
    site: Arc<Site>,
    hosted: HostedSite<Reach>,
}

impl Hosting {
    fn new() -> Hosting {
        Hosting::paced(Duration::from_millis(5))
    }

    /// With each of the site's seconds lasting `second`.
    fn paced(second: Duration) -> Hosting {
        let server = Arc::new(Server::default());
        server.offer_files(true);
        server.require_entitlement(TOKEN);
        let site = Arc::new(Site {
            state: Mutex::new(SiteState {
                started: Vec::new(),
                codes: Vec::new(),
                grants: Vec::new(),
                refusals: Vec::new(),
                slow_downs: 0,
                lose: None,
                astray: None,
                asked: Vec::new(),
                interval: 1,
                expires_in: 3600,
                secrets: Vec::new(),
            }),
            server: server.clone(),
        });
        let hosted = HostedSite::new(SITE, Reach(site.clone()), api()).with_second(second);
        Hosting {
            server,
            site,
            hosted,
        }
    }

    fn time(&self) -> u64 {
        self.server.time()
    }
}

/// A keychain in memory that counts its reads.
#[derive(Default)]
struct Keys {
    held: MemoryKeychain,
    gets: AtomicUsize,
}

impl Keys {
    fn names(&self) -> Vec<String> {
        self.held.names()
    }

    fn gets(&self) -> usize {
        self.gets.load(Ordering::SeqCst)
    }
}

impl Keychain for Keys {
    fn get(&self, name: &str) -> Result<Option<Zeroizing<Vec<u8>>>, KeychainError> {
        self.gets.fetch_add(1, Ordering::SeqCst);
        self.held.get(name)
    }

    fn set(&self, name: &str, secret: &[u8]) -> Result<(), KeychainError> {
        self.held.set(name, secret)
    }

    fn delete(&self, name: &str) -> Result<(), KeychainError> {
        self.held.delete(name)
    }
}

/// An [`IdentityFile`] whose writes, those of a move's identity with its link alone, or switch to
/// the identity a move stored, can be made to fail.
struct Store {
    file: IdentityFile,
    fail: AtomicBool,
    stop_link: AtomicBool,
    stop_switch: AtomicBool,
    next_unavailable: AtomicBool,
}

impl Store {
    fn fail(&self, fail: bool) {
        self.fail.store(fail, Ordering::SeqCst);
    }

    fn stop_switch(&self, stop: bool) {
        self.stop_switch.store(stop, Ordering::SeqCst);
    }

    fn failing(&self) -> Result<(), BoxError> {
        match self.fail.load(Ordering::SeqCst) {
            true => Err("the store refused".into()),
            false => Ok(()),
        }
    }
}

impl CredentialStore for Store {
    async fn load(&self) -> Result<Option<Identity>, BoxError> {
        self.file.load().await
    }

    async fn store(&self, identity: &Identity) -> Result<(), BoxError> {
        self.failing()?;
        self.file.store(identity).await
    }

    async fn remove(&self) -> Result<(), BoxError> {
        self.file.remove().await
    }

    async fn load_next(&self) -> Result<Option<Identity>, BoxError> {
        self.file.load_next().await
    }

    async fn store_next(&self, identity: &Identity) -> Result<(), BoxError> {
        self.failing()?;
        if identity.link.is_some() && self.stop_link.load(Ordering::SeqCst) {
            return Err("stopped before the link was stored".into());
        }
        self.file.store_next(identity).await
    }

    async fn remove_next(&self) -> Result<(), BoxError> {
        self.file.remove_next().await
    }

    async fn switch_to_next(&self) -> Result<(), BoxError> {
        if self.stop_switch.load(Ordering::SeqCst) {
            return Err("stopped before the switch".into());
        }
        self.file.switch_to_next().await
    }

    async fn peek(&self) -> Result<Option<Peeked>, BoxError> {
        self.file.peek().await
    }

    async fn peek_next(&self) -> Result<Option<Peeked>, BoxError> {
        if self.next_unavailable.load(Ordering::SeqCst) {
            return Err("destination is temporarily unavailable".into());
        }
        self.file.peek_next().await
    }

    async fn secrets_in_file(&self) -> bool {
        CredentialStore::secrets_in_file(&self.file).await
    }
}

/// One device's library.
struct Device {
    dir: PathBuf,
    library: Library,
    store: Store,
    keys: Option<Arc<Keys>>,
}

async fn open(dir: &Path) -> Library {
    let mut config = Config::new(options(&dir.join("library.db")), registry());
    config.state_dir = Some(dir.to_path_buf());
    Library::open(config, (), &()).await.unwrap().library
}

fn store_in(dir: &Path, keys: Option<&Arc<Keys>>) -> Store {
    let file = IdentityFile::new(dir);
    Store {
        file: match keys {
            Some(keys) => file.with_keychain(keys.clone()),
            None => file,
        },
        fail: AtomicBool::new(false),
        stop_link: AtomicBool::new(false),
        stop_switch: AtomicBool::new(false),
        next_unavailable: AtomicBool::new(false),
    }
}

async fn device_with(name: &str, title: &str, keychain: bool) -> Device {
    let dir = scratch(name);
    let mut conn = options(&dir.join("library.db")).connect().await.unwrap();
    sqlx::query(SCHEMA).execute(&mut conn).await.unwrap();
    sqlx::query("INSERT INTO books (title) VALUES (?)")
        .bind(title)
        .execute(&mut conn)
        .await
        .unwrap();
    conn.close().await.unwrap();
    let keys = keychain.then(|| Arc::new(Keys::default()));
    Device {
        library: open(&dir).await,
        store: store_in(&dir, keys.as_ref()),
        dir,
        keys,
    }
}

async fn device(name: &str) -> Device {
    device_with(name, "Middlemarch", true).await
}

impl Device {
    async fn start(&self, h: &Hosting) -> Result<LinkStarted, MembershipError> {
        self.library
            .start_link(&h.hosted, SERVER, &self.store, "Study")
            .await
    }

    async fn poll(&self, h: &Hosting) -> Result<LinkPolled, MembershipError> {
        self.library
            .poll_link(&h.hosted, &*h.server, &self.store, &(), || h.time())
            .await
    }

    /// Polls until the link is no longer pending.
    async fn settle(&self, h: &Hosting) -> Result<LinkPolled, MembershipError> {
        for _ in 0..50 {
            match self.poll(h).await? {
                LinkPolled::Pending => {}
                other => return Ok(other),
            }
        }
        panic!("still pending");
    }

    /// Links and creates the library, or links the one it syncs with.
    async fn linked(&self, h: &Hosting) -> Identity {
        self.start(h).await.unwrap();
        h.site.approve();
        match self.settle(h).await.unwrap() {
            LinkPolled::Linked(identity) => *identity,
            other => panic!("not linked: {other:?}"),
        }
    }

    /// The library's grant is stored, and the server cannot be reached to create it.
    async fn confirmed_not_created(&self, h: &Hosting) {
        self.start(h).await.unwrap();
        h.site.approve();
        h.server.down(true);
        let got = self.settle(h).await;
        h.server.down(false);
        assert!(matches!(got, Err(MembershipError::Client(_))), "{got:?}");
    }

    async fn renew(&self, h: &Hosting) -> Result<LibraryStatus, MembershipError> {
        self.library
            .renew_by_link(&h.hosted, &*h.server, &self.store, || h.time())
            .await
    }

    async fn create_with_token(&self, h: &Hosting) -> Result<Identity, MembershipError> {
        self.library
            .create(&*h.server, SERVER, &self.store, Some(TOKEN), || h.time())
            .await
    }

    async fn join(&self, h: &Hosting, code: &str) -> Result<Identity, MembershipError> {
        self.library
            .join(&*h.server, SERVER, &self.store, code, || h.time())
            .await
    }

    async fn stage(&self) -> Option<LinkStage> {
        self.library
            .link_status(&self.store)
            .await
            .unwrap()
            .map(|status| status.stage)
    }

    async fn remake_waiting(&self) -> bool {
        self.library
            .link_status(&self.store)
            .await
            .unwrap()
            .is_some_and(|status| status.remake_waiting)
    }

    async fn identity(&self) -> Identity {
        self.store.load().await.unwrap().expect("an identity")
    }

    async fn on(&self) -> LibraryId {
        self.identity().await.credentials.library_id()
    }

    fn names(&self) -> Vec<String> {
        self.keys.as_ref().expect("a keychain").names()
    }

    async fn sync(&self, h: &Hosting) {
        let credentials = self.identity().await.credentials;
        self.library
            .sync(&*h.server, &credentials, || h.time(), &mut ())
            .await
            .unwrap();
    }

    async fn add(&self, title: &str) {
        let mut conn = self.library.connect().await.unwrap();
        sqlx::query("INSERT INTO books (title) VALUES (?)")
            .bind(title)
            .execute(&mut conn)
            .await
            .unwrap();
    }

    async fn titles(&self) -> Vec<String> {
        let mut conn = options(&self.dir.join("library.db"))
            .connect()
            .await
            .unwrap();
        sqlx::query_scalar("SELECT title FROM books ORDER BY title")
            .fetch_all(&mut conn)
            .await
            .unwrap()
    }

    async fn remake_link(
        &self,
        h: &Hosting,
        seen: LibraryId,
    ) -> Result<LinkStarted, MembershipError> {
        self.library
            .start_remake_link(
                &h.hosted,
                &*h.server,
                &self.store,
                &(),
                seen,
                false,
                "Study",
                || h.time(),
            )
            .await
    }

    async fn follow(&self, h: &Hosting, seen: LibraryId, code: &str) -> Identity {
        self.library
            .follow(
                &*h.server,
                &*h.server,
                SERVER,
                &self.store,
                &(),
                seen,
                code,
                || h.time(),
            )
            .await
            .unwrap()
    }

    fn next_file(&self) -> PathBuf {
        self.dir.join(NEXT_IDENTITY_FILE)
    }

    /// The same device after a restart.
    async fn reopen(self) -> Device {
        drop(self.library);
        Device {
            library: open(&self.dir).await,
            store: store_in(&self.dir, self.keys.as_ref()),
            dir: self.dir,
            keys: self.keys,
        }
    }
}

async fn converge(devices: &[&Device], h: &Hosting) {
    for _ in 0..3 {
        for d in devices {
            d.sync(h).await;
        }
    }
}

/// Every file under `dir`, with its bytes.
fn files(dir: &Path) -> Vec<(PathBuf, Vec<u8>)> {
    let mut out = Vec::new();
    for entry in std::fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            out.extend(files(&path));
        } else {
            out.push((path.clone(), std::fs::read(&path).unwrap()));
        }
    }
    out
}

fn holds(bytes: &[u8], secret: &str) -> bool {
    bytes.windows(secret.len()).any(|w| w == secret.as_bytes())
}

fn linked(polled: Result<LinkPolled, MembershipError>) -> Identity {
    match polled {
        Ok(LinkPolled::Linked(identity)) => *identity,
        other => panic!("not linked: {other:?}"),
    }
}

#[tokio::test]
async fn a_newer_schema_blocks_hosted_creation_and_keeps_an_approved_grant_for_retry() {
    struct Guard;
    impl fongo_sync_app::Hooks for Guard {
        async fn check_schema(&self, conn: &mut sqlx::SqliteConnection) -> Result<(), BoxError> {
            let version: i64 = sqlx::query_scalar("PRAGMA user_version")
                .fetch_one(conn)
                .await?;
            if version > 1 {
                return Err("unsupported books schema".into());
            }
            Ok(())
        }
    }

    let h = Hosting::new();
    let d = device("schema-link").await;
    let mut config = Config::new(options(&d.dir.join("library.db")), registry());
    config.state_dir = Some(d.dir.clone());
    let old = Library::open(config, Guard, &()).await.unwrap().library;
    let mut conn = d.library.connect().await.unwrap();
    sqlx::query("PRAGMA user_version = 2")
        .execute(&mut conn)
        .await
        .unwrap();
    let start = || old.start_link(&h.hosted, SERVER, &d.store, "Study");
    assert!(matches!(start().await, Err(MembershipError::Schema(_))));
    assert!(d.store.load().await.unwrap().is_none());
    assert!(h.site.started().is_empty());

    sqlx::query("PRAGMA user_version = 1")
        .execute(&mut conn)
        .await
        .unwrap();
    start().await.unwrap();
    let id = h.site.started()[0];
    sqlx::query("PRAGMA user_version = 2")
        .execute(&mut conn)
        .await
        .unwrap();
    h.site.approve();
    let result = old
        .poll_link(&h.hosted, &*h.server, &d.store, &(), || h.time())
        .await;
    assert!(
        matches!(result, Err(MembershipError::Schema(_))),
        "{result:?}"
    );
    assert_eq!(h.site.count(Step::Entitlement), 0);
    assert!(h.server.libraries().is_empty());
    assert_eq!(d.stage().await, Some(LinkStage::Confirmed));
    let created = linked(d.poll(&h).await);
    assert_eq!(created.credentials.library_id(), id);
    assert_eq!(h.site.count(Step::Entitlement), 1);
    assert_eq!(h.site.started(), [id]);
}

/// The whole flow: a code to show, pending until the user confirms, then the library created
/// with a token the grant fetched, and renewed through the grant later. The polling code, the
/// grant and the tokens are in no file and nothing shown; the grant is in the keychain, with the
/// device's secrets.
#[tokio::test]
async fn a_device_links_creates_and_renews_with_its_secrets_only_in_the_keychain() {
    let h = Hosting::paced(Duration::from_millis(20));
    let d = device("flow").await;
    let started = d.start(&h).await.unwrap();
    assert_eq!(started.user_code, "BCDF-0000");
    assert_eq!(started.verification_uri, format!("{SITE}/link"));
    assert_eq!(started.expires_in, 3600);
    let [library] = h.site.started()[..] else {
        panic!("not one link: {:?}", h.site.started());
    };
    assert_eq!(h.site.labels(), ["Study"]);
    let Some(LinkStage::Waiting {
        user_code,
        verification_uri,
        ..
    }) = d.stage().await
    else {
        panic!("not waiting");
    };
    assert_eq!(
        (user_code, verification_uri),
        (started.user_code.clone(), started.verification_uri.clone())
    );

    assert!(matches!(d.poll(&h).await, Ok(LinkPolled::Pending)));
    assert!(matches!(d.poll(&h).await, Ok(LinkPolled::Pending)));
    h.site.approve();
    let identity = linked(d.poll(&h).await);
    let times = h.site.times(Step::Poll);
    assert_eq!(times.len(), 3);
    for pair in times.windows(2) {
        assert!(
            pair[1] - pair[0] >= Duration::from_millis(20),
            "polled too soon"
        );
    }
    assert_eq!(identity.credentials.library_id(), library);
    assert_eq!(d.on().await, library);
    assert_eq!(h.server.devices(), 1);
    assert_eq!(h.site.count(Step::Entitlement), 1);
    assert_eq!(d.stage().await, Some(LinkStage::Linked));
    assert!(!d.remake_waiting().await);

    h.server.lapse();
    assert!(d.renew(&h).await.unwrap().entitled);
    assert_eq!(h.site.count(Step::Entitlement), 2);

    let secrets = h.site.secrets();
    assert_eq!(secrets.len(), 4, "a polling code, a grant and two tokens");
    for (path, bytes) in files(&d.dir) {
        for secret in &secrets {
            assert!(!holds(&bytes, secret), "{secret} in {}", path.display());
        }
    }
    let keys = d.keys.as_ref().unwrap();
    let [item] = &keys.names()[..] else {
        panic!("not one item: {:?}", keys.names());
    };
    assert!(holds(&keys.held.get(item).unwrap().unwrap(), &secrets[1]));
    let status = d.library.link_status(&d.store).await.unwrap();
    for shown in [
        format!("{started:?}"),
        format!("{identity:?}"),
        format!("{:?}", d.identity().await),
        format!("{status:?}"),
        format!("{:?}", d.library),
    ] {
        for secret in &secrets {
            assert!(!shown.contains(secret.as_str()), "{secret} in {shown}");
        }
    }
}

/// Without a keychain the grant is kept in the identity file, which only its owner reads, and
/// nowhere else.
#[tokio::test]
async fn without_a_keychain_the_grant_is_kept_in_the_identity_file_only() {
    let h = Hosting::new();
    let d = device_with("no-keychain", "Middlemarch", false).await;
    d.linked(&h).await;
    let secrets = h.site.secrets();
    let identity = d.dir.join(IDENTITY_FILE);
    for (path, bytes) in files(&d.dir) {
        assert_eq!(
            holds(&bytes, &secrets[1]),
            path == identity,
            "{}",
            path.display()
        );
        assert!(!holds(&bytes, &secrets[0]) && !holds(&bytes, &secrets[2]));
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = std::fs::metadata(&identity).unwrap().permissions().mode();
        assert_eq!(mode & 0o777, 0o600);
    }
    let read = IdentityFile::new(&d.dir).load().await.unwrap().unwrap();
    let link = read.link.unwrap();
    assert_eq!(link.site, SITE);
    assert_eq!(link.grant.unwrap().expose(), secrets[1]);
    assert!(d.renew(&h).await.unwrap().entitled);
}

/// `slow_down` adds five of the site's seconds to the interval, and the next poll waits for it.
#[tokio::test]
async fn slow_down_adds_five_seconds_to_the_interval() {
    let h = Hosting::paced(Duration::from_millis(20));
    let d = device("slow-down").await;
    d.start(&h).await.unwrap();
    h.site.slow_down(1);
    assert!(matches!(d.poll(&h).await, Ok(LinkPolled::Pending)));
    h.site.approve();
    linked(d.poll(&h).await);
    let times = h.site.times(Step::Poll);
    assert!(
        times[1] - times[0] >= Duration::from_millis(115),
        "{:?}",
        times[1] - times[0]
    );
}

/// An expired code says so and leaves nothing to poll; so does one that expires here first,
/// without asking the site. Starting again links the same library.
#[tokio::test]
async fn an_expired_link_is_started_again() {
    let h = Hosting::new();
    let d = device("expired").await;
    d.start(&h).await.unwrap();
    h.site.expire();
    assert!(matches!(d.poll(&h).await, Ok(LinkPolled::Expired)));
    assert_eq!(d.stage().await, Some(LinkStage::Unfinished));
    let got = d.poll(&h).await;
    assert!(matches!(got, Err(MembershipError::NotLinked)), "{got:?}");

    h.site.pace(60, 1);
    d.start(&h).await.unwrap();
    let polls = h.site.count(Step::Poll);
    assert!(matches!(d.poll(&h).await, Ok(LinkPolled::Expired)));
    assert_eq!(h.site.count(Step::Poll), polls);

    h.site.pace(1, 3600);
    d.start(&h).await.unwrap();
    h.site.approve();
    linked(d.settle(&h).await);
    let started = h.site.started();
    assert_eq!(started.len(), 3);
    assert!(started.iter().all(|s| *s == started[0]), "one library");
    assert_eq!(d.on().await, started[0]);
}

/// A code the user refused stops the link, and nothing is created.
#[tokio::test]
async fn a_denied_link_stops() {
    let h = Hosting::new();
    let d = device("denied").await;
    d.start(&h).await.unwrap();
    h.site.deny();
    assert!(matches!(d.poll(&h).await, Ok(LinkPolled::Denied)));
    let got = d.poll(&h).await;
    assert!(matches!(got, Err(MembershipError::NotLinked)), "{got:?}");
    assert_eq!(h.site.count(Step::Poll), 1);
    assert_eq!(h.server.devices(), 0);
    assert_eq!(d.stage().await, Some(LinkStage::Unfinished));
}

/// A link the site revoked says so at renewal, also after a restart, and again without asking
/// the site; abandoning it forgets it and keeps the library, and a second abandon finds nothing.
#[tokio::test]
async fn a_revoked_link_says_so_and_abandoning_it_forgets_it() {
    let h = Hosting::new();
    let d = device("revoked").await;
    d.linked(&h).await;
    d.sync(&h).await;
    h.site.revoke();
    let got = d.renew(&h).await;
    assert!(matches!(got, Err(MembershipError::LinkRevoked)), "{got:?}");
    d.sync(&h).await;
    assert_eq!(d.stage().await, Some(LinkStage::Revoked));
    let d = d.reopen().await;
    assert_eq!(d.stage().await, Some(LinkStage::Revoked));
    let asked = h.site.count(Step::Entitlement);
    let got = d.renew(&h).await;
    assert!(matches!(got, Err(MembershipError::LinkRevoked)), "{got:?}");
    assert_eq!(h.site.count(Step::Entitlement), asked);

    let abandoned = d.library.abandon_link(&d.store).await.unwrap();
    assert!(abandoned.revoked, "{abandoned:?}");
    assert!(!abandoned.was_confirmed);
    assert_eq!(abandoned.site.as_deref(), Some(SITE));
    assert_eq!(d.stage().await, None);
    d.sync(&h).await;
    let again = d.library.abandon_link(&d.store).await.unwrap();
    assert_eq!(again.site, None, "{again:?}");
    assert!(!again.revoked && !again.was_confirmed);
    let got = d.renew(&h).await;
    assert!(matches!(got, Err(MembershipError::NotLinked)), "{got:?}");
}

/// A revoked link is linked again as the library stands, keeping the library and the device.
#[tokio::test]
async fn a_revoked_link_is_linked_again() {
    let h = Hosting::new();
    let d = device("relinked").await;
    let made = d.linked(&h).await;
    h.site.revoke();
    assert_eq!(d.stage().await, Some(LinkStage::Linked));
    let got = d.renew(&h).await;
    assert!(matches!(got, Err(MembershipError::LinkRevoked)), "{got:?}");
    assert_eq!(d.stage().await, Some(LinkStage::Revoked));

    let elsewhere = d
        .library
        .start_link(
            &h.hosted,
            "https://elsewhere.example.org",
            &d.store,
            "Study",
        )
        .await;
    assert!(
        matches!(elsewhere, Err(MembershipError::AlreadySyncs)),
        "{elsewhere:?}"
    );
    let again = d.linked(&h).await;
    assert_eq!(
        again.credentials.recovery_code(),
        made.credentials.recovery_code()
    );
    assert_eq!(h.server.devices(), 1);
    assert_eq!(d.stage().await, Some(LinkStage::Linked));
    assert!(d.renew(&h).await.unwrap().entitled);
    let started = h.site.started();
    assert_eq!(started, [started[0], started[0]]);
}

/// A grant the site stopped accepting before the library was created says so, and the library
/// is linked again, the same one.
#[tokio::test]
async fn a_grant_revoked_before_the_library_is_created_is_linked_again() {
    let h = Hosting::new();
    let d = device("revoked-early").await;
    d.start(&h).await.unwrap();
    h.site.approve();
    h.site
        .refuse(Step::Entitlement, 401, Some("invalid_token"), None);
    let got = d.settle(&h).await;
    assert!(matches!(got, Err(MembershipError::LinkRevoked)), "{got:?}");
    assert_eq!(d.stage().await, Some(LinkStage::Revoked));
    let got = d.poll(&h).await;
    assert!(matches!(got, Err(MembershipError::NotLinked)), "{got:?}");
    d.linked(&h).await;
    let started = h.site.started();
    assert_eq!(started, [started[0], started[0]]);
    assert_eq!(d.on().await, started[0]);
}

/// A renewal needs a link: a library not syncing, or made with a token, is told so.
#[tokio::test]
async fn renewing_without_a_link_says_to_link() {
    let h = Hosting::new();
    let d = device("unlinked").await;
    let got = d.renew(&h).await;
    assert!(matches!(got, Err(MembershipError::Off)), "{got:?}");
    d.create_with_token(&h).await.unwrap();
    let got = d.renew(&h).await;
    assert!(matches!(got, Err(MembershipError::NotLinked)), "{got:?}");
    assert_eq!(d.stage().await, None);
}

/// Each answer lost on its way back is repeated safely: a lost start starts again with the same
/// library; a lost grant is a link the site no longer knows, started again; a lost token and a
/// lost create are finished by polling again, registering one device.
#[tokio::test]
async fn a_lost_answer_at_each_step_is_repeated() {
    let h = Hosting::new();
    let d = device("lost").await;
    h.site.lose(Step::Start);
    let got = d.start(&h).await;
    assert!(
        matches!(got, Err(MembershipError::SiteUnavailable)),
        "{got:?}"
    );
    d.start(&h).await.unwrap();

    h.site.approve();
    h.site.lose(Step::Poll);
    let got = d.poll(&h).await;
    assert!(
        matches!(got, Err(MembershipError::SiteUnavailable)),
        "{got:?}"
    );
    let got = d.poll(&h).await;
    assert!(matches!(got, Err(MembershipError::LinkLost)), "{got:?}");
    d.start(&h).await.unwrap();
    h.site.approve();

    h.site.lose(Step::Entitlement);
    let got = d.settle(&h).await;
    assert!(
        matches!(got, Err(MembershipError::SiteUnavailable)),
        "{got:?}"
    );
    assert_eq!(d.stage().await, Some(LinkStage::Confirmed));

    h.server.reset_after(Endpoint::Create, 1);
    let got = d.poll(&h).await;
    assert!(matches!(got, Err(MembershipError::Client(_))), "{got:?}");
    assert_eq!(h.server.devices(), 1);
    assert_eq!(d.stage().await, Some(LinkStage::Confirmed));
    linked(d.poll(&h).await);
    linked(d.poll(&h).await);
    assert_eq!(h.server.devices(), 1);
    let started = h.site.started();
    assert_eq!(started.len(), 3);
    assert!(started.iter().all(|s| *s == started[0]), "one library");
    assert_eq!(d.on().await, started[0]);
}

/// The site's refusals each read as something the user can act on.
#[tokio::test]
async fn the_sites_refusals_say_what_to_do() {
    let h = Hosting::new();
    let d = device("refusals").await;
    let busy = |retry_after| MembershipError::SiteBusy { retry_after };
    let refused = |code: &str| MembershipError::SiteRefused { code: code.into() };
    for (status, code, retry_after, expected) in [
        (429, Some("slow_down"), Some(30), busy(30)),
        (429, None, Some(99_999), busy(3600)),
        (429, None, Some(99_999_999_999_999_999_999_999), busy(3600)),
        (429, None, None, busy(60)),
        (503, Some("busy"), None, busy(1)),
        (
            400,
            Some("invalid_request"),
            None,
            refused("invalid_request"),
        ),
        (403, None, None, refused("status 403")),
        (401, None, None, refused("status 401")),
        (401, Some("invalid_client"), None, refused("invalid_client")),
        (400, Some("Not A Code"), None, refused("status 400")),
        (
            503,
            Some("unavailable"),
            Some(300),
            MembershipError::SiteUnavailable,
        ),
        (500, None, None, MembershipError::SiteUnavailable),
    ] {
        h.site.refuse(Step::Start, status, code, retry_after);
        let got = d.start(&h).await.unwrap_err();
        assert_eq!(
            format!("{got:?}"),
            format!("{expected:?}"),
            "{status} {code:?}"
        );
    }

    d.start(&h).await.unwrap();
    h.site.refuse(Step::Poll, 401, Some("invalid_client"), None);
    let got = d.poll(&h).await;
    assert!(
        matches!(&got, Err(MembershipError::SiteRefused { code }) if code == "invalid_client"),
        "{got:?}"
    );
    assert!(
        matches!(d.stage().await, Some(LinkStage::Waiting { .. })),
        "{:?}",
        d.stage().await
    );
    h.site.refuse(Step::Poll, 500, None, None);
    let got = d.poll(&h).await;
    assert!(
        matches!(got, Err(MembershipError::SiteUnavailable)),
        "{got:?}"
    );
    h.site.refuse(Step::Poll, 429, None, Some(2));
    assert!(matches!(d.poll(&h).await, Ok(LinkPolled::Pending)));
    h.site.approve();
    h.site.refuse(Step::Entitlement, 503, Some("busy"), Some(1));
    let got = d.settle(&h).await;
    assert!(
        matches!(got, Err(MembershipError::SiteBusy { retry_after: 1 })),
        "{got:?}"
    );
    h.site
        .refuse(Step::Entitlement, 429, Some("slow_down"), None);
    let got = d.poll(&h).await;
    assert!(
        matches!(got, Err(MembershipError::SiteBusy { retry_after: 60 })),
        "{got:?}"
    );
    linked(d.poll(&h).await);
    let started = h.site.started();
    assert!(started.iter().all(|s| *s == started[0]), "one library");
}

/// An answer for another library, or a page off the site, is not taken.
#[tokio::test]
async fn an_answer_for_another_library_or_site_is_not_taken() {
    let h = Hosting::new();
    let d = device("astray").await;
    h.site.astray(Step::Start);
    let got = d.start(&h).await;
    assert!(
        matches!(got, Err(MembershipError::SiteUnavailable)),
        "{got:?}"
    );

    d.start(&h).await.unwrap();
    h.site.approve();
    h.site.astray(Step::Poll);
    let got = d.poll(&h).await;
    assert!(
        matches!(got, Err(MembershipError::SiteUnavailable)),
        "{got:?}"
    );
    assert!(!d.library.grant_waiting().await);
    assert!(d.identity().await.link.unwrap().grant.is_none());

    let got = d.poll(&h).await;
    assert!(matches!(got, Err(MembershipError::LinkLost)), "{got:?}");
    d.start(&h).await.unwrap();
    h.site.approve();
    h.site.astray(Step::Entitlement);
    let got = d.settle(&h).await;
    assert!(
        matches!(got, Err(MembershipError::SiteUnavailable)),
        "{got:?}"
    );
    assert_eq!(h.server.devices(), 0);
    linked(d.poll(&h).await);
}

/// A device's name for the site is 1 to 64 visible characters once trimmed; others are refused
/// before anything is stored or sent.
#[tokio::test]
async fn a_device_name_for_the_site_is_visible_and_short() {
    let h = Hosting::new();
    let d = device("label").await;
    let long = "a".repeat(65);
    for label in [
        "",
        "   ",
        "\u{200b}",
        "Study\u{200b}",
        "Stu\ndy",
        "\u{202e}Study",
        &long,
    ] {
        let got = d
            .library
            .start_link(&h.hosted, SERVER, &d.store, label)
            .await;
        assert!(
            matches!(got, Err(MembershipError::Label)),
            "{label:?}: {got:?}"
        );
    }
    assert!(h.site.started().is_empty());
    assert!(d.store.load().await.unwrap().is_none());
    let longest = "é".repeat(64);
    for label in ["  Study  ", &longest] {
        d.library
            .start_link(&h.hosted, SERVER, &d.store, label)
            .await
            .unwrap();
        d.library.abandon_link(&d.store).await.unwrap();
    }
    assert_eq!(h.site.labels(), ["Study".to_owned(), longest]);
}

/// A library syncing with another server is not linked, and the site is not asked; a poll at
/// another site than the link's is refused.
#[tokio::test]
async fn a_library_on_another_server_or_a_poll_at_another_site_is_refused() {
    let h = Hosting::new();
    let d = device("other-server").await;
    d.create_with_token(&h).await.unwrap();
    let got = d
        .library
        .start_link(&h.hosted, "https://other.example.org", &d.store, "Study")
        .await;
    assert!(matches!(got, Err(MembershipError::AlreadySyncs)), "{got:?}");
    assert!(h.site.started().is_empty());

    let e = device("other-site").await;
    e.start(&h).await.unwrap();
    let other = HostedSite::new(
        "https://other-site.example.org",
        Reach(h.site.clone()),
        api(),
    );
    let got = e
        .library
        .poll_link(&other, &*h.server, &e.store, &(), || h.time())
        .await;
    assert!(matches!(got, Err(MembershipError::OtherSite)), "{got:?}");
    let got = e
        .library
        .renew_by_link(&other, &*h.server, &e.store, || h.time())
        .await;
    assert!(matches!(got, Err(MembershipError::Off)), "{got:?}");
}

/// A grant the store refused is held in memory, said to be held, and stored by the next poll
/// without asking the site again, which then creates the library.
#[tokio::test]
async fn a_grant_that_could_not_be_stored_is_held_and_stored_later() {
    let h = Hosting::new();
    let d = device("held").await;
    d.start(&h).await.unwrap();
    assert!(!d.library.grant_waiting().await);
    h.site.approve();
    d.store.fail(true);
    let got = d.settle(&h).await;
    assert!(matches!(got, Err(MembershipError::Store(_))), "{got:?}");
    assert!(d.library.grant_waiting().await);
    assert_eq!(d.stage().await, Some(LinkStage::Confirmed));
    let polls = h.site.count(Step::Poll);
    let got = d.poll(&h).await;
    assert!(matches!(got, Err(MembershipError::Store(_))), "{got:?}");
    d.store.fail(false);
    linked(d.poll(&h).await);
    assert_eq!(h.site.count(Step::Poll), polls);
    assert!(!d.library.grant_waiting().await);
    assert_eq!(h.server.devices(), 1);
}

/// A restart after the grant was stored and before the library was created is finished by
/// polling, from the grant stored.
#[tokio::test]
async fn a_restart_after_the_grant_is_stored_finishes_by_polling() {
    let h = Hosting::new();
    let d = device("restart").await;
    d.confirmed_not_created(&h).await;
    let d = d.reopen().await;
    assert_eq!(d.stage().await, Some(LinkStage::Confirmed));
    assert!(!d.library.grant_waiting().await);
    let polls = h.site.count(Step::Poll);
    linked(d.poll(&h).await);
    assert_eq!(h.site.count(Step::Poll), polls);
    assert_eq!(h.server.devices(), 1);
    assert_eq!(d.stage().await, Some(LinkStage::Linked));
}

/// Two polls at once both answer the library linked, which is created once.
#[tokio::test]
async fn two_polls_at_once_both_answer_linked() {
    let h = Hosting::new();
    let d = device("two-polls").await;
    d.start(&h).await.unwrap();
    h.site.approve();
    let (one, two) = tokio::join!(d.settle(&h), d.settle(&h));
    let (one, two) = (linked(one), linked(two));
    assert_eq!(one.credentials.library_id(), two.credentials.library_id());
    assert_eq!(h.server.libraries().len(), 1);
    assert_eq!(h.server.devices(), 1);
}

/// The status reads no secret: the keychain is not asked at any stage.
#[tokio::test]
async fn the_status_never_reads_the_keychain() {
    let h = Hosting::new();
    let d = device("status").await;
    let keys = d.keys.clone().unwrap();
    let mut stages = Vec::new();
    let mut look = async |d: &Device| {
        let gets = keys.gets();
        stages.push(d.stage().await);
        assert_eq!(keys.gets(), gets, "{stages:?}");
    };
    look(&d).await;
    d.start(&h).await.unwrap();
    look(&d).await;
    h.site.approve();
    h.server.down(true);
    d.settle(&h).await.unwrap_err();
    h.server.down(false);
    look(&d).await;
    let d = d.reopen().await;
    look(&d).await;
    linked(d.poll(&h).await);
    look(&d).await;
    h.site.revoke();
    d.renew(&h).await.unwrap_err();
    look(&d).await;
    let shown: Vec<_> = stages
        .iter()
        .map(|stage| {
            format!("{stage:?}")
                .split([' ', '{', '('])
                .next()
                .unwrap()
                .to_owned()
        })
        .collect();
    assert_eq!(
        shown,
        ["None", "Some", "Some", "Some", "Some", "Some"],
        "{stages:?}"
    );
    assert!(matches!(stages[1], Some(LinkStage::Waiting { .. })));
    assert_eq!(stages[2], Some(LinkStage::Confirmed));
    assert_eq!(stages[3], Some(LinkStage::Confirmed));
    assert_eq!(stages[4], Some(LinkStage::Linked));
    assert_eq!(stages[5], Some(LinkStage::Revoked));
}

/// Abandoning a link while sync is off forgets the credentials it stored, with their keychain
/// item and any grant, and says whether the user had confirmed it; the next link is for a new
/// library.
#[tokio::test]
async fn abandoning_a_link_forgets_it_and_says_whether_it_was_confirmed() {
    let h = Hosting::new();
    let d = device("abandon").await;
    d.start(&h).await.unwrap();
    let abandoned = d.library.abandon_link(&d.store).await.unwrap();
    assert!(!abandoned.was_confirmed);
    assert_eq!(abandoned.site.as_deref(), Some(SITE));
    assert!(d.store.load().await.unwrap().is_none());
    assert_eq!(d.names(), Vec::<String>::new());
    assert_eq!(d.stage().await, None);

    d.confirmed_not_created(&h).await;
    let abandoned = d.library.abandon_link(&d.store).await.unwrap();
    assert!(abandoned.was_confirmed);
    assert_eq!(abandoned.site.as_deref(), Some(SITE));
    assert!(d.store.load().await.unwrap().is_none());
    assert_eq!(d.names(), Vec::<String>::new());
    let got = d.poll(&h).await;
    assert!(matches!(got, Err(MembershipError::NotLinked)), "{got:?}");

    d.linked(&h).await;
    let started = h.site.started();
    assert_eq!(started.len(), 3);
    assert!(started[0] != started[1] && started[1] != started[2] && started[0] != started[2]);
    assert_eq!(h.server.devices(), 1);
    let abandoned = d.library.abandon_link(&d.store).await.unwrap();
    assert_eq!(abandoned.site, None);
    assert!(!abandoned.was_confirmed);
    assert_eq!(d.stage().await, Some(LinkStage::Linked));
}

/// A grant held for a library not created yet keeps a new start, a create and a join from
/// replacing it, until the link is abandoned; so does a code waiting for the user.
#[tokio::test]
async fn nothing_replaces_a_link_under_way() {
    let h = Hosting::new();
    let d = device("under-way").await;
    let e = device("joined").await;
    let code = e
        .create_with_token(&h)
        .await
        .unwrap()
        .credentials
        .recovery_code();

    d.start(&h).await.unwrap();
    let (polled, created) = tokio::join!(d.poll(&h), d.create_with_token(&h));
    assert!(matches!(polled, Ok(LinkPolled::Pending)), "{polled:?}");
    assert!(
        matches!(created, Err(MembershipError::LinkUnderWay)),
        "{created:?}"
    );
    let stored = d.on().await;
    let got = d.start(&h).await;
    assert!(matches!(got, Err(MembershipError::LinkUnderWay)), "{got:?}");
    let got = d.create_with_token(&h).await;
    assert!(matches!(got, Err(MembershipError::LinkUnderWay)), "{got:?}");
    let got = d.library.prepare_create(SERVER, &d.store).await;
    assert!(matches!(got, Err(MembershipError::LinkUnderWay)), "{got:?}");
    let got = d.join(&h, &code).await;
    assert!(matches!(got, Err(MembershipError::LinkUnderWay)), "{got:?}");
    assert_eq!(d.on().await, stored);
    d.library.abandon_link(&d.store).await.unwrap();

    d.confirmed_not_created(&h).await;
    let stored = d.on().await;
    let got = d.start(&h).await;
    assert!(matches!(got, Err(MembershipError::LinkUnderWay)), "{got:?}");
    let got = d.create_with_token(&h).await;
    assert!(matches!(got, Err(MembershipError::LinkUnderWay)), "{got:?}");
    let got = d.library.prepare_create(SERVER, &d.store).await;
    assert!(matches!(got, Err(MembershipError::LinkUnderWay)), "{got:?}");
    let got = d.join(&h, &code).await;
    assert!(matches!(got, Err(MembershipError::LinkUnderWay)), "{got:?}");
    assert_eq!(d.on().await, stored);
    assert_eq!(d.stage().await, Some(LinkStage::Confirmed));
    d.library.abandon_link(&d.store).await.unwrap();
    d.join(&h, &code).await.unwrap();
    assert_eq!(d.on().await, e.on().await);
}

/// An identity file keeps the link, its grant among the secrets, in the file or the keychain,
/// for the device's own identity and a move's; a peek reads it without the keychain.
#[tokio::test]
async fn an_identity_file_keeps_the_link() {
    let grant = Grant::new("grant-in-the-secrets");
    assert!(!format!("{grant:?}").contains("grant-in-the-secrets"));
    let links = [
        None,
        Some(Link {
            site: SITE.into(),
            grant: None,
            revoked: false,
        }),
        Some(Link {
            site: SITE.into(),
            grant: Some(grant.clone()),
            revoked: false,
        }),
        Some(Link {
            site: SITE.into(),
            grant: None,
            revoked: true,
        }),
    ];
    for keychain in [false, true] {
        for link in &links {
            let dir = scratch("link-format");
            let keys = Arc::new(Keys::default());
            let file = match keychain {
                true => IdentityFile::new(&dir).with_keychain(keys.clone()),
                false => IdentityFile::new(&dir),
            };
            let mut identity = Identity::new(
                Credentials::for_new_library().unwrap(),
                SERVER,
                Purpose::Create,
            );
            identity.link = link.clone();
            file.store(&identity).await.unwrap();
            file.store_next(&identity).await.unwrap();
            for loaded in [file.load().await.unwrap(), file.load_next().await.unwrap()] {
                assert_eq!(loaded.unwrap().link, *link, "{keychain} {link:?}");
            }
            let gets = keys.gets();
            let seen = link.as_ref().map(LinkSeen::of);
            for peeked in [file.peek().await.unwrap(), file.peek_next().await.unwrap()] {
                let peeked = peeked.unwrap();
                assert_eq!(peeked.link, seen, "{keychain} {link:?}");
                assert_eq!(peeked.library, identity.credentials.library_id());
                assert_eq!(peeked.registration, Registration::Pending);
            }
            assert_eq!(keys.gets(), gets);
            let in_file = std::fs::read(dir.join(IDENTITY_FILE)).unwrap();
            assert_eq!(
                holds(&in_file, grant.expose()),
                !keychain && link.as_ref().is_some_and(|l| l.grant.is_some()),
                "{keychain} {link:?}"
            );
        }
    }

    let dir = scratch("link-byte");
    let file = IdentityFile::new(&dir);
    let identity = Identity::new(
        Credentials::for_new_library().unwrap(),
        SERVER,
        Purpose::Create,
    );
    file.store(&identity).await.unwrap();
    let mut bytes = std::fs::read(dir.join(IDENTITY_FILE)).unwrap();
    let at = 9 + 2 + SERVER.len() + 32;
    assert_eq!(bytes[at], 0);
    bytes[at] = 4;
    std::fs::write(dir.join(IDENTITY_FILE), &bytes).unwrap();
    assert!(file.load().await.is_err());
    assert!(file.peek().await.is_err());
}

/// A linked library is made anew through its site once its server deleted it: the user confirms
/// a link for the new library, which is made with the site's token and moved to; another device
/// follows it, and links it again, since the old link does not cover it.
#[tokio::test]
async fn a_linked_library_is_made_anew_through_its_site_and_followed_by_linking_again() {
    let h = Hosting::new();
    let d = device("remade-d").await;
    let made = d.linked(&h).await;
    let e = device_with("remade-e", "Romola", true).await;
    e.join(&h, &made.credentials.recovery_code()).await.unwrap();
    e.linked(&h).await;
    converge(&[&d, &e], &h).await;
    let old = d.on().await;
    h.server.delete(old);

    d.remake_link(&h, old).await.unwrap();
    assert!(matches!(d.stage().await, Some(LinkStage::Waiting { .. })));
    assert!(!d.remake_waiting().await);
    h.site.approve();
    let remade = linked(d.settle(&h).await);
    let new = d.on().await;
    assert_ne!(new, old);
    assert_eq!(remade.credentials.library_id(), new);
    assert_eq!(h.server.libraries().len(), 2);
    assert_eq!(d.stage().await, Some(LinkStage::Linked));
    assert_eq!(*h.site.started().last().unwrap(), new);
    assert!(!d.next_file().exists());

    e.follow(&h, old, &remade.credentials.recovery_code()).await;
    assert_eq!(e.on().await, new);
    assert_eq!(e.stage().await, Some(LinkStage::Unfinished));
    let got = e.renew(&h).await;
    assert!(matches!(got, Err(MembershipError::NotLinked)), "{got:?}");
    e.linked(&h).await;
    assert_eq!(e.stage().await, Some(LinkStage::Linked));
    converge(&[&d, &e], &h).await;
    for device in [&d, &e] {
        assert_eq!(device.titles().await, ["Middlemarch", "Romola"]);
    }
    h.server.lapse();
    assert!(e.renew(&h).await.unwrap().entitled);
    assert!(d.renew(&h).await.unwrap().entitled);
}

/// A linked library made anew with a token, or following one made anew, that stops once the
/// database moved and before the new identity has the site's link: the sync that finishes the
/// move links it to the same site, to be confirmed there again, as one that never stopped.
#[tokio::test]
async fn a_move_finished_by_a_sync_keeps_the_site_it_was_linked_to() {
    for following in [false, true] {
        let h = Hosting::new();
        let d = device("finished-link").await;
        let made = d.linked(&h).await;
        let e = device_with("finished-link-other", "Romola", true).await;
        e.join(&h, &made.credentials.recovery_code()).await.unwrap();
        converge(&[&d, &e], &h).await;
        let old = d.on().await;
        h.server.delete(old);

        d.store.stop_link.store(true, Ordering::SeqCst);
        let token = h.site.mint();
        let remake = async |device: &Device| {
            let asked = Remake {
                seen: old,
                entitlement: Some(&token),
                force: false,
            };
            device
                .library
                .remake(
                    &*h.server,
                    &*h.server,
                    SERVER,
                    &device.store,
                    &(),
                    asked,
                    || h.time(),
                )
                .await
        };
        let stopped = if following {
            let code = remake(&e).await.unwrap().credentials.recovery_code();
            d.library
                .follow(
                    &*h.server,
                    &*h.server,
                    SERVER,
                    &d.store,
                    &(),
                    old,
                    &code,
                    || h.time(),
                )
                .await
        } else {
            remake(&d).await
        };
        assert!(
            matches!(stopped, Err(MembershipError::Store(_))),
            "{stopped:?}"
        );
        assert_eq!(d.on().await, old);
        let d = d.reopen().await;

        let synced = d
            .library
            .sync_stored(&*h.server, &d.store, || h.time(), &mut ())
            .await
            .unwrap();
        let new = d.on().await;
        assert_ne!(new, old);
        assert_eq!(synced.moved_to, Some(new));
        let link = d.identity().await.link;
        assert_eq!(
            link.map(|l| (l.site, l.grant.is_some(), l.revoked)),
            Some((SITE.to_owned(), false, false)),
            "following: {following}"
        );
        assert_eq!(d.stage().await, Some(LinkStage::Unfinished));
        assert!(!d.next_file().exists());
        h.server.delete(new);
        d.remake_link(&h, new).await.unwrap();
    }
}

/// A remake through the site needs a link, and asks first whether the server still serves the
/// library.
#[tokio::test]
async fn a_remake_through_the_site_needs_a_link_and_a_library_not_served() {
    let h = Hosting::new();
    let d = device("remake-unlinked").await;
    d.create_with_token(&h).await.unwrap();
    let old = d.on().await;
    h.server.delete(old);
    let got = d.remake_link(&h, old).await;
    assert!(matches!(got, Err(MembershipError::NotLinked)), "{got:?}");

    let e = device("remake-served").await;
    e.linked(&h).await;
    let got = e.remake_link(&h, e.on().await).await;
    assert!(matches!(got, Err(MembershipError::StillServed)), "{got:?}");
    let got = e.remake_link(&h, old).await;
    assert!(
        matches!(got, Err(MembershipError::LibraryChanged)),
        "{got:?}"
    );
    assert_eq!(h.site.started().len(), 1);
    assert!(!e.next_file().exists());
}

/// Abandoning a remake under way through the site comes to nothing: its new library's
/// credentials go with their keychain item, before the site confirmed it and after, while no
/// create went out with them, and no later poll makes it.
#[tokio::test]
async fn an_abandoned_remake_through_the_site_comes_to_nothing() {
    let h = Hosting::new();
    let d = device("remake-abandoned").await;
    d.linked(&h).await;
    let old = d.on().await;
    h.server.delete(old);

    d.remake_link(&h, old).await.unwrap();
    assert!(d.next_file().exists());
    assert_eq!(d.names().len(), 2);
    let abandoned = d.library.abandon_link(&d.store).await.unwrap();
    assert!(!abandoned.was_confirmed);
    assert_eq!(abandoned.site.as_deref(), Some(SITE));
    assert!(!d.next_file().exists());
    assert_eq!(d.names().len(), 1);
    assert_eq!(d.stage().await, Some(LinkStage::Linked));

    d.remake_link(&h, old).await.unwrap();
    let remade = *h.site.started().last().unwrap();
    h.site.approve();
    h.server.down(true);
    let got = d.settle(&h).await;
    h.server.down(false);
    assert!(
        matches!(got, Err(MembershipError::NotChecked(_))),
        "{got:?}"
    );
    let abandoned = d.library.abandon_link(&d.store).await.unwrap();
    assert!(abandoned.was_confirmed);
    assert_eq!(abandoned.site.as_deref(), Some(SITE));
    assert!(!d.next_file().exists());
    assert_eq!(d.names().len(), 1);
    linked(d.poll(&h).await);
    assert_eq!(d.on().await, old);
    assert_eq!(h.server.libraries().len(), 1);

    d.remake_link(&h, old).await.unwrap();
    let anew = *h.site.started().last().unwrap();
    assert_ne!(anew, remade);
    h.site.approve();
    linked(d.settle(&h).await);
    assert_eq!(d.on().await, anew);
    assert_eq!(h.server.libraries().len(), 2);
}

/// Credentials a create went out with stay when a remake through the site is abandoned, since
/// the library may exist: here a remake with a token made it and lost its answer. The next remake
/// through the site finds it.
#[tokio::test]
async fn an_abandoned_remake_through_the_site_keeps_credentials_a_create_went_out_with() {
    let h = Hosting::new();
    let d = device("remake-sent").await;
    d.linked(&h).await;
    let old = d.on().await;
    h.server.delete(old);
    h.server.reset_after(Endpoint::Create, 1);
    let token = h.site.mint();
    let asked = Remake {
        seen: old,
        entitlement: Some(&token),
        force: false,
    };
    let got = d
        .library
        .remake(&*h.server, &*h.server, SERVER, &d.store, &(), asked, || {
            h.time()
        })
        .await;
    assert!(matches!(got, Err(MembershipError::Client(_))), "{got:?}");
    let next = d.store.load_next().await.unwrap().unwrap();
    assert!(next.create_sent);
    let made = next.credentials.library_id();
    assert_eq!(h.server.libraries().len(), 2);

    d.remake_link(&h, old).await.unwrap();
    assert_eq!(*h.site.started().last().unwrap(), made);
    let abandoned = d.library.abandon_link(&d.store).await.unwrap();
    assert!(!abandoned.was_confirmed);
    assert!(d.next_file().exists());
    assert!(!d.remake_waiting().await);
    assert_eq!(d.names().len(), 2);

    d.remake_link(&h, old).await.unwrap();
    assert_eq!(*h.site.started().last().unwrap(), made);
    h.site.approve();
    linked(d.settle(&h).await);
    assert_eq!(d.on().await, made);
    assert_eq!(h.server.libraries().len(), 2);
    assert_eq!(d.names().len(), 1);
}

/// A remake through the site is refused, before the site is asked and again as it finishes, while
/// the library left holds what this device has not read. The refusal at the end keeps the link and
/// its grant, so that a sync and one more poll finish it.
#[tokio::test]
async fn a_remake_through_the_site_does_not_give_up_what_was_not_read() {
    let h = Hosting::new();
    let (d, e) = (device("lose-first").await, device("lose-second").await);
    let code = d.linked(&h).await.credentials.recovery_code();
    e.library
        .join(&*h.server, SERVER, &e.store, &code, || h.time())
        .await
        .unwrap();
    let old = d.on().await;
    d.sync(&h).await;
    let unread = |got: &Result<(), MembershipError>| {
        matches!(
            got,
            Err(MembershipError::WouldLose {
                changes: 0,
                files: 0,
                unread: Some(1),
                notices: 0
            })
        )
    };
    let start = |discard: bool| {
        let (library, h, store) = (&d.library, &h, &d.store);
        async move {
            let (site, server) = (&h.hosted, &*h.server);
            let clock = || h.time();
            let started = match discard {
                true => {
                    library
                        .start_remake_link_and_discard(
                            site, server, store, old, true, "Study", clock,
                        )
                        .await
                }
                false => {
                    library
                        .start_remake_link(site, server, store, &(), old, true, "Study", clock)
                        .await
                }
            };
            started.map(drop)
        }
    };
    e.sync(&h).await;
    d.sync(&h).await;
    e.add("Romola").await;
    e.sync(&h).await;
    let asked = h.site.started().len();
    let got = start(false).await;
    assert!(unread(&got), "{got:?}");
    assert_eq!(h.site.started().len(), asked);

    d.sync(&h).await;
    start(false).await.unwrap();
    e.add("Felix Holt").await;
    e.sync(&h).await;
    h.site.approve();
    let got = d.settle(&h).await.map(drop);
    assert!(unread(&got), "{got:?}");
    assert_eq!(d.on().await, old);
    assert_eq!(h.server.libraries().len(), 1);
    d.sync(&h).await;
    linked(d.settle(&h).await);
    assert_ne!(d.on().await, old);
    assert_eq!(h.server.libraries().len(), 2);
    let titles = d.titles().await;
    assert!(
        ["Felix Holt", "Romola"]
            .iter()
            .all(|t| titles.iter().any(|of| of == t)),
        "{titles:?}"
    );
}

/// A remake through the site whose finish failed once the user confirmed is finished only by its
/// own link: a poll while it is under way tries again and moves. Abandoned, it comes to nothing:
/// the abandon says it was confirmed, and the new library's credentials and grant go; then
/// neither a poll nor a link started for this library makes the new library or moves this one,
/// nor does a poll after a restart, which asks the user to confirm again. One abandoned before
/// the user confirmed comes to nothing too.
#[tokio::test]
async fn a_remake_through_the_site_is_finished_only_by_its_own_link() {
    for later in [
        "a poll",
        "a plain link",
        "unconfirmed, then a plain link",
        "a restart",
        "a retry",
    ] {
        let h = Hosting::new();
        let d = device("remake-own-link").await;
        d.linked(&h).await;
        let old = d.on().await;
        h.server.delete(old);
        d.remake_link(&h, old).await.unwrap();
        let confirmed = later != "unconfirmed, then a plain link";
        if confirmed {
            h.site.approve();
            h.site
                .refuse(Step::Entitlement, 503, Some("unavailable"), None);
            let got = d.settle(&h).await;
            assert!(
                matches!(got, Err(MembershipError::SiteUnavailable)),
                "{later}: {got:?}"
            );
            assert_eq!(h.server.libraries().len(), 1, "{later}");
            assert_eq!(d.stage().await, Some(LinkStage::Confirmed), "{later}");
            assert!(!d.library.grant_waiting().await, "{later}");
            assert!(!d.remake_waiting().await, "{later}: its link carries it on");
        }
        if later == "a retry" {
            linked(d.poll(&h).await);
            assert_ne!(d.on().await, old);
            assert_eq!(h.server.libraries().len(), 2);
            assert_eq!(d.stage().await, Some(LinkStage::Linked));
            continue;
        }
        let d = if later == "a restart" {
            let d = d.reopen().await;
            assert_eq!(d.stage().await, Some(LinkStage::Linked));
            assert!(d.remake_waiting().await, "the restart forgot the link");
            linked(d.poll(&h).await);
            assert_eq!(d.on().await, old);
            assert_eq!(h.server.libraries().len(), 1);
            d
        } else {
            d
        };
        let abandoned = d.library.abandon_link(&d.store).await.unwrap();
        assert_eq!(abandoned.was_confirmed, confirmed, "{later}");
        assert_eq!(abandoned.site.as_deref(), Some(SITE), "{later}");
        assert!(!d.next_file().exists(), "{later}");
        assert!(!d.remake_waiting().await, "{later}");
        assert_eq!(d.names().len(), 1, "{later}");
        if later.ends_with("a plain link") {
            d.linked(&h).await;
        } else {
            linked(d.poll(&h).await);
        }
        assert_eq!(d.on().await, old, "{later}");
        assert_eq!(h.server.libraries().len(), 1, "{later}");
        assert_eq!(d.stage().await, Some(LinkStage::Linked), "{later}");
    }
}

/// A remake confirmed before a restart is confirmed again after it, and makes the same library.
#[tokio::test]
async fn a_remake_confirmed_before_a_restart_is_confirmed_again_and_makes_the_same_library() {
    let h = Hosting::new();
    let d = device("remake-restart").await;
    d.linked(&h).await;
    let old = d.on().await;
    h.server.delete(old);
    d.remake_link(&h, old).await.unwrap();
    let new = *h.site.started().last().unwrap();
    for again in [d.remake_link(&h, old).await, d.start(&h).await] {
        assert!(
            matches!(again, Err(MembershipError::LinkUnderWay)),
            "{again:?}"
        );
    }
    h.site.approve();
    h.site
        .refuse(Step::Entitlement, 503, Some("unavailable"), None);
    d.settle(&h).await.unwrap_err();
    let d = d.reopen().await;
    assert!(d.remake_waiting().await);
    d.remake_link(&h, old).await.unwrap();
    assert_eq!(*h.site.started().last().unwrap(), new);
    assert!(!d.remake_waiting().await);
    h.site.approve();
    linked(d.settle(&h).await);
    assert_eq!(d.on().await, new);
    assert_eq!(h.server.libraries().len(), 2);
    assert_eq!(d.names().len(), 1);
}

/// A remake through the site is finished only from the library it was started from: one this
/// library left meanwhile, as when another process moved it, makes nothing.
#[tokio::test]
async fn a_remake_through_the_site_finishes_only_from_the_library_it_was_started_from() {
    let h = Hosting::new();
    let d = device("remake-left").await;
    d.linked(&h).await;
    let old = d.on().await;
    h.server.delete(old);
    d.remake_link(&h, old).await.unwrap();
    let mut elsewhere = Identity::new(
        Credentials::for_new_library().unwrap(),
        SERVER,
        Purpose::Join,
    );
    elsewhere.registration = Registration::Member;
    d.store.store(&elsewhere).await.unwrap();
    h.site.approve();
    let got = d.settle(&h).await;
    assert!(
        matches!(got, Err(MembershipError::LibraryChanged)),
        "{got:?}"
    );
    assert_eq!(h.server.libraries().len(), 1);
    assert_eq!(d.on().await, elsewhere.credentials.library_id());
}

#[tokio::test]
async fn an_unavailable_destination_cannot_hide_a_hosted_remake() {
    let h = Hosting::new();
    let d = device("retry-remake-status").await;
    d.linked(&h).await;
    let old = d.on().await;
    h.server.delete(old);
    d.remake_link(&h, old).await.unwrap();
    let waiting = d.stage().await;
    assert!(matches!(waiting, Some(LinkStage::Waiting { .. })));
    d.store.next_unavailable.store(true, Ordering::SeqCst);
    let status = d.library.link_status(&d.store).await;
    assert!(
        matches!(status, Err(MembershipError::Store(_))),
        "{status:?}"
    );
    d.store.next_unavailable.store(false, Ordering::SeqCst);
    assert_eq!(d.stage().await, waiting);
    h.site.approve();
    linked(d.settle(&h).await);
    assert_ne!(d.on().await, old);
}

#[tokio::test]
async fn suspended_capture_during_a_hosted_remake_keeps_the_grant_for_retry() {
    use fongo_sync_client::sqlite::Error;
    let h = Hosting::new();
    let d = device("paused-remake-link").await;
    d.linked(&h).await;
    let old = d.on().await;
    h.server.delete(old);
    d.remake_link(&h, old).await.unwrap();
    let new = *h.site.started().last().unwrap();
    let mut conn = d.library.connect().await.unwrap();
    d.library.replica().suspend(&mut conn).await.unwrap();
    let tokens = h.site.count(Step::Entitlement);
    h.site.approve();
    let got = d.settle(&h).await;
    assert_eq!(h.site.count(Step::Entitlement), tokens);
    assert!(matches!(
        got,
        Err(MembershipError::Kernel(Error::Suspended))
    ));
    assert_eq!(d.stage().await, Some(LinkStage::Confirmed));
    assert_eq!(d.on().await, old);

    d.library.settle().await.unwrap();
    linked(d.poll(&h).await);
    assert_eq!(d.on().await, new);
    assert_eq!(h.site.count(Step::Entitlement), tokens + 1);
    assert_eq!(h.server.libraries().len(), 2);
}

#[tokio::test]
async fn newer_client_tables_after_approval_preserve_the_grant_without_requesting_entitlement() {
    let h = Hosting::new();
    let d = device("client-upgrade-remake-link").await;
    d.linked(&h).await;
    d.sync(&h).await;
    let old = d.on().await;
    h.server.delete(old);
    d.remake_link(&h, old).await.unwrap();
    let new = *h.site.started().last().unwrap();
    let mut conn = d.library.connect().await.unwrap();
    let layout: i64 = sqlx::query_scalar("SELECT layout FROM fongo_client_meta")
        .fetch_one(&mut conn)
        .await
        .unwrap();
    sqlx::query("UPDATE fongo_client_meta SET layout = 1000")
        .execute(&mut conn)
        .await
        .unwrap();
    let tokens = h.site.count(Step::Entitlement);
    h.site.approve();
    let got = d.settle(&h).await;
    assert_eq!(h.site.count(Step::Entitlement), tokens);
    assert!(
        matches!(
            got,
            Err(MembershipError::Move(
                fongo_sync_client::Error::NewerClientTables { found: 1000, .. }
            ))
        ),
        "{got:?}"
    );
    assert_eq!(d.stage().await, Some(LinkStage::Confirmed));
    assert_eq!(d.on().await, old);
    assert_eq!(h.server.libraries().len(), 1);

    sqlx::query("UPDATE fongo_client_meta SET layout = ?")
        .bind(layout)
        .execute(&mut conn)
        .await
        .unwrap();
    linked(d.poll(&h).await);
    assert_eq!(d.on().await, new);
    assert_eq!(h.site.count(Step::Entitlement), tokens + 1);
    assert_eq!(h.server.libraries().len(), 2);
}

#[tokio::test]
async fn a_newer_registry_during_a_remake_link_stops_before_requesting_entitlement() {
    use fongo_sync_client::sqlite::{Error, Replica};
    let h = Hosting::new();
    let d = device("upgrade-remake-link").await;
    d.linked(&h).await;
    let old = d.on().await;
    h.server.delete(old);
    d.remake_link(&h, old).await.unwrap();
    let mut conn = d.library.connect().await.unwrap();
    sqlx::query("ALTER TABLE books ADD COLUMN review TEXT")
        .execute(&mut conn)
        .await
        .unwrap();
    let newer = Registry::new(vec![
        Collection::minted("books", "books", "id")
            .field("title")
            .field("review"),
    ])
    .unwrap();
    Replica::new(newer).install(&mut conn).await.unwrap();
    let tokens = h.site.count(Step::Entitlement);
    h.site.approve();
    let got = d.settle(&h).await;
    assert!(
        matches!(&got, Err(MembershipError::Kernel(Error::NewerRegistry { field, .. })) if field == "review"),
        "{got:?}"
    );
    assert_eq!(h.site.count(Step::Entitlement), tokens);
    assert_eq!(h.server.libraries().len(), 1);
    assert_eq!(d.on().await, old);
}

/// A grant given after the library was made anew with a token, while its remake through the
/// site waited for the user, is kept with the library moved to, which it was given for.
#[tokio::test]
async fn a_grant_given_after_a_remake_with_a_token_goes_with_the_library_moved_to() {
    let h = Hosting::new();
    let d = device("remake-token-meanwhile").await;
    d.linked(&h).await;
    let old = d.on().await;
    h.server.delete(old);
    d.remake_link(&h, old).await.unwrap();
    let new = *h.site.started().last().unwrap();
    let token = h.site.mint();
    let asked = Remake {
        seen: old,
        entitlement: Some(&token),
        force: false,
    };
    d.library
        .remake(&*h.server, &*h.server, SERVER, &d.store, &(), asked, || {
            h.time()
        })
        .await
        .unwrap();
    assert_eq!(d.on().await, new);
    h.site.approve();
    linked(d.settle(&h).await);
    assert_eq!(d.on().await, new);
    assert_eq!(d.stage().await, Some(LinkStage::Linked));
    assert_eq!(h.server.libraries().len(), 2);
    h.server.lapse();
    assert!(d.renew(&h).await.unwrap().entitled);
}

/// Credentials stored for a create on another server give way to a remake through the site
/// while no create went out with them, and refuse it once one may have.
#[tokio::test]
async fn credentials_for_another_server_give_way_unless_a_create_went_out() {
    let h = Hosting::new();
    let d = device("remake-other-server").await;
    d.linked(&h).await;
    let old = d.on().await;
    h.server.delete(old);
    let mut elsewhere = Identity::new(
        Credentials::for_new_library().unwrap(),
        "https://other.example.org",
        Purpose::Create,
    );
    elsewhere.create_sent = true;
    d.store.store_next(&elsewhere).await.unwrap();
    let got = d.remake_link(&h, old).await;
    assert!(
        matches!(got, Err(MembershipError::RemakeUnfinished)),
        "{got:?}"
    );
    assert_eq!(h.site.started().len(), 1);

    elsewhere.create_sent = false;
    d.store.store_next(&elsewhere).await.unwrap();
    d.remake_link(&h, old).await.unwrap();
    let new = *h.site.started().last().unwrap();
    assert_ne!(new, elsewhere.credentials.library_id());
    h.site.approve();
    linked(d.settle(&h).await);
    assert_eq!(d.on().await, new);
    assert_eq!(d.identity().await.server, SERVER);
}

/// A linked library is not made anew without a token: the remake is refused before anything is
/// asked or stored, so a follow of the library another device made through the site goes ahead.
#[tokio::test]
async fn a_linked_library_is_not_made_anew_without_a_token() {
    let h = Hosting::new();
    let d = device("tokenless-d").await;
    let made = d.linked(&h).await;
    let e = device_with("tokenless-e", "Romola", true).await;
    e.join(&h, &made.credentials.recovery_code()).await.unwrap();
    e.linked(&h).await;
    converge(&[&d, &e], &h).await;
    let old = d.on().await;
    h.server.delete(old);

    let (creates, lists) = (
        h.server.count(Endpoint::Create),
        h.server.count(Endpoint::Devices),
    );
    let asked = Remake {
        seen: old,
        entitlement: None,
        force: false,
    };
    let got = d
        .library
        .remake(&*h.server, &*h.server, SERVER, &d.store, &(), asked, || {
            h.time()
        })
        .await;
    assert!(
        matches!(got, Err(MembershipError::EntitlementNeeded)),
        "{got:?}"
    );
    assert!(!d.next_file().exists());
    assert_eq!(h.server.count(Endpoint::Create), creates);
    assert_eq!(h.server.count(Endpoint::Devices), lists);

    e.remake_link(&h, old).await.unwrap();
    h.site.approve();
    let remade = linked(e.settle(&h).await);
    d.follow(&h, old, &remade.credentials.recovery_code()).await;
    assert_eq!(d.on().await, e.on().await);
    assert_eq!(h.server.libraries().len(), 2);
    converge(&[&d, &e], &h).await;
    assert_eq!(d.titles().await, ["Middlemarch", "Romola"]);
}

/// A remake whose first create the server refused for want of an entitlement, with a token that
/// is not one or with none where the library is not linked, leaves no credentials behind: the
/// device follows the library another made through the site.
#[tokio::test]
async fn a_remake_refused_for_its_entitlement_gives_way_to_a_follow() {
    for (linked_d, token) in [(true, Some("not-a-token")), (false, None)] {
        let h = Hosting::new();
        let d = device("unentitled-d").await;
        let made = if linked_d {
            d.linked(&h).await
        } else {
            d.create_with_token(&h).await.unwrap()
        };
        let e = device_with("unentitled-e", "Romola", true).await;
        e.join(&h, &made.credentials.recovery_code()).await.unwrap();
        e.linked(&h).await;
        converge(&[&d, &e], &h).await;
        let old = d.on().await;
        h.server.delete(old);
        let asked = Remake {
            seen: old,
            entitlement: token,
            force: false,
        };
        let got = d
            .library
            .remake(&*h.server, &*h.server, SERVER, &d.store, &(), asked, || {
                h.time()
            })
            .await;
        assert!(
            matches!(
                got,
                Err(MembershipError::EntitlementNeeded | MembershipError::EntitlementRefused(_))
            ),
            "{got:?}"
        );
        assert!(!d.next_file().exists());
        assert_eq!(h.server.libraries().len(), 1);

        e.remake_link(&h, old).await.unwrap();
        h.site.approve();
        let remade = linked(e.settle(&h).await);
        d.follow(&h, old, &remade.credentials.recovery_code()).await;
        assert_eq!(d.on().await, e.on().await);
        converge(&[&d, &e], &h).await;
        assert_eq!(d.titles().await, ["Middlemarch", "Romola"]);
    }
}

/// A move that committed and stopped before its switch, from a library the server deleted, is
/// finished by the next sync of the stored identity, which syncs the library moved to. Without a
/// move to finish, the server's refusal is the sync's.
#[tokio::test]
async fn a_sync_of_the_stored_identity_finishes_a_move_stopped_before_its_switch() {
    let h = Hosting::new();
    let d = device("stopped-switch").await;
    d.linked(&h).await;
    let old = d.on().await;
    h.server.delete(old);
    let got = d
        .library
        .sync_stored(&*h.server, &d.store, || h.time(), &mut ())
        .await;
    assert!(
        matches!(&got, Err(SyncError::Client(e)) if e.standing() == Some(Standing::LibraryDeleted)),
        "{got:?}"
    );

    d.remake_link(&h, old).await.unwrap();
    h.site.approve();
    d.store.stop_switch(true);
    let got = d.settle(&h).await;
    assert!(matches!(got, Err(MembershipError::Store(_))), "{got:?}");
    d.store.stop_switch(false);
    let new = d
        .store
        .load_next()
        .await
        .unwrap()
        .unwrap()
        .credentials
        .library_id();
    let d = d.reopen().await;
    let credentials = d.identity().await.credentials;
    let got = d
        .library
        .sync(&*h.server, &credentials, || h.time(), &mut ())
        .await;
    assert!(got.is_err(), "{got:?}");
    let synced = d
        .library
        .sync_stored(&*h.server, &d.store, || h.time(), &mut ())
        .await
        .unwrap();
    assert_eq!(synced.moved_to, Some(new));
    assert!(!synced.rounds.is_empty());
    assert_eq!(d.on().await, new);
    assert!(!d.next_file().exists());
    assert_eq!(d.stage().await, Some(LinkStage::Linked));

    let e = device_with("stopped-switch-e", "Romola", true).await;
    e.join(&h, &d.identity().await.credentials.recovery_code())
        .await
        .unwrap();
    converge(&[&d, &e], &h).await;
    assert_eq!(e.titles().await, ["Middlemarch", "Romola"]);
    let again = d
        .library
        .sync_stored(&*h.server, &d.store, || h.time(), &mut ())
        .await
        .unwrap();
    assert_eq!(again.moved_to, None);
}

/// Abandoning a link once a remake with a token committed its move leaves the credentials it
/// registered as they are: the move finished, the library moved to shows its link unfinished,
/// and links again.
#[tokio::test]
async fn abandoning_after_a_remake_committed_leaves_the_link_to_the_library_moved_to() {
    let h = Hosting::new();
    let d = device("abandon-committed").await;
    d.linked(&h).await;
    // The record a sync keeps of the old library is what the move changes, and what finishing it
    // reads.
    d.sync(&h).await;
    let old = d.on().await;
    h.server.delete(old);
    d.store.stop_switch(true);
    let asked = Remake {
        seen: old,
        entitlement: Some(TOKEN),
        force: false,
    };
    let got = d
        .library
        .remake(&*h.server, &*h.server, SERVER, &d.store, &(), asked, || {
            h.time()
        })
        .await;
    assert!(matches!(got, Err(MembershipError::Store(_))), "{got:?}");
    d.store.stop_switch(false);
    let stored = d.store.load_next().await.unwrap().unwrap();
    let new = stored.credentials.library_id();

    d.library.abandon_link(&d.store).await.unwrap();
    let kept = d.store.load_next().await.unwrap().unwrap();
    assert_eq!(kept.credentials.library_id(), new);
    assert_eq!(kept.registration, stored.registration);
    assert_eq!(kept.link.map(|link| link.site), Some(SITE.to_owned()));
    d.library.finish_move(&d.store, new).await.unwrap();
    assert_eq!(d.on().await, new);
    assert_eq!(d.stage().await, Some(LinkStage::Unfinished));
    d.linked(&h).await;
    assert_eq!(d.on().await, new);
    assert_eq!(d.stage().await, Some(LinkStage::Linked));
}

/// Abandoning a link ends a poll's wait for its next turn, however long the site asked it to
/// wait: the poll answers pending without asking the site, and the link is gone.
#[tokio::test]
async fn abandoning_ends_the_wait_of_a_poll_under_way() {
    let h = Arc::new(Hosting::paced(Duration::from_secs(1)));
    let d = Arc::new(device("abandon-wait").await);
    d.start(&h).await.unwrap();
    h.site.refuse(Step::Poll, 429, None, Some(3600));
    assert!(matches!(d.poll(&h).await, Ok(LinkPolled::Pending)));
    let polls = h.site.count(Step::Poll);
    let waiting = tokio::spawn({
        let (d, h) = (d.clone(), h.clone());
        async move { d.poll(&h).await }
    });
    tokio::time::sleep(Duration::from_millis(200)).await;
    let abandoned = tokio::time::timeout(Duration::from_secs(10), d.library.abandon_link(&d.store))
        .await
        .expect("the abandon ended the poll's wait")
        .unwrap();
    assert!(!abandoned.was_confirmed);
    let polled = tokio::time::timeout(Duration::from_secs(10), waiting)
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(polled, Ok(LinkPolled::Pending)), "{polled:?}");
    assert_eq!(h.site.count(Step::Poll), polls);
    assert_eq!(d.stage().await, None);
    let got = d.poll(&h).await;
    assert!(matches!(got, Err(MembershipError::NotLinked)), "{got:?}");
}
