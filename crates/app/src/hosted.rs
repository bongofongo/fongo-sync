//! Linking a library to a subscription on a hosted site, which gives the entitlement tokens a
//! server takes ([`Library::start_link`]), and making a linked library anew through its site
//! ([`Library::start_remake_link`]).
//!
//! The site's flow is OAuth 2.0 device authorisation (RFC 8628). The device stores its
//! credentials first, then asks the site to start a link for the library's id and is given a
//! short code for the user to type on the site, and a secret polling code kept in memory only.
//! It polls until the user confirms or refuses; confirmed, the site gives a grant, once, which is
//! stored with the identity ([`Link`]). The grant fetches a token, which lives a few minutes and
//! is used at once, never kept: to create the library, to make it anew, and to renew it later.
//! Every step can be repeated after a lost answer: the credentials and the grant are stored
//! before anything depends on them.
//!
//! The polling code, the grant and the token are never shown, logged or returned in an error.

use std::fmt;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, SystemTime};

use fongo_sync_client::protocol::LibraryId;
use fongo_sync_client::protocol::api::LibraryStatus;
use fongo_sync_client::sqlite::Installed;
use fongo_sync_client::{Credentials, FileStore, Method, Request, Transport};
use serde::Deserialize;
use sqlx::sqlite::SqliteConnection;
use tokio::time::Instant;
use zeroize::Zeroizing;

use crate::library::{Hooks, Library};
use crate::membership::{
    Ask, CredentialStore, Identity, Losses, MembershipError, Purpose, Registration, drop_next,
    keep, keep_next,
};
use crate::moving::{Going, still_served};

/// A site answers in a few hundred bytes; anything much larger is not the site.
const SITE_LIMIT: usize = 16 << 10;
/// What the site's `slow_down` adds to the polling interval, in its seconds, as RFC 8628 says.
const SLOW_DOWN: u64 = 5;

/// A hosted site's grant: a bearer secret that fetches entitlement tokens for one library.
#[derive(Clone, PartialEq, Eq)]
pub struct Grant(Zeroizing<String>);

impl Grant {
    pub fn new(grant: impl Into<String>) -> Grant {
        Grant(Zeroizing::new(grant.into()))
    }

    /// The grant itself, for a [`CredentialStore`] to keep with the device's secrets.
    pub fn expose(&self) -> &str {
        &self.0
    }
}

impl fmt::Debug for Grant {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Grant(..)")
    }
}

/// An identity's link to a subscription on a hosted site, which a [`CredentialStore`] keeps with
/// it, the grant among the secrets.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Link {
    /// The site's origin, as [`HostedSite::origin`] gives it.
    pub site: String,
    /// The site's grant, once the user confirmed the link; none before, and none once revoked.
    pub grant: Option<Grant>,
    /// The site answered that it no longer accepts the grant this link held, which is forgotten.
    pub revoked: bool,
}

impl Link {
    pub(crate) fn at(site: &str) -> Link {
        Link {
            site: site.to_owned(),
            grant: None,
            revoked: false,
        }
    }
}

/// A [`Link`] as a status shows it, without its grant.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LinkSeen {
    pub site: String,
    /// A grant is stored.
    pub granted: bool,
    pub revoked: bool,
}

impl LinkSeen {
    pub fn of(link: &Link) -> LinkSeen {
        LinkSeen {
            site: link.site.clone(),
            granted: link.grant.is_some(),
            revoked: link.revoked,
        }
    }
}

/// A hosted site's API: where its three endpoints are, and the type of grant it gives.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SiteApi {
    /// Where a link starts: a `POST` of `{"library_id", "label"}`, answered with RFC 8628's
    /// device authorisation response.
    pub start: String,
    /// Where a link is polled: a `POST` of `{"device_code"}`, answered with RFC 8628's errors
    /// until the user confirms, and then once with `{"grant", "library_id", "token_type"}`.
    pub poll: String,
    /// Where a grant fetches a token: a `POST` with the grant as its bearer token, answered with
    /// `{"token", "library_id"}`.
    pub entitlement: String,
    /// The `token_type` of the site's grants.
    pub grant_type: String,
}

/// A hosted site, reached through a [`Transport`] of its own.
pub struct HostedSite<T> {
    transport: T,
    origin: String,
    api: SiteApi,
    second: Duration,
}

impl<T: Transport> HostedSite<T> {
    /// The site at `origin`, `scheme://host[:port]`, reached through `transport`, which should
    /// refuse plain http but to this computer or a private network, as `fongo-sync-http`'s does.
    pub fn new(origin: impl Into<String>, transport: T, api: SiteApi) -> HostedSite<T> {
        let mut origin = origin.into();
        while origin.ends_with('/') {
            origin.pop();
        }
        HostedSite {
            transport,
            origin,
            api,
            second: Duration::from_secs(1),
        }
    }

    /// How long a second of the site's pacing lasts here: one second, unless a test runs it
    /// faster.
    pub fn with_second(mut self, second: Duration) -> HostedSite<T> {
        self.second = second;
        self
    }

    pub fn origin(&self) -> &str {
        &self.origin
    }

    fn seconds(&self, n: u64) -> Duration {
        self.second
            .saturating_mul(u32::try_from(n).unwrap_or(u32::MAX))
    }

    async fn post(
        &self,
        path: &str,
        body: Option<Vec<u8>>,
        grant: Option<&Grant>,
    ) -> Result<Reply, MembershipError> {
        let mut headers = Vec::new();
        if body.is_some() {
            headers.push(("content-type", "application/json".to_owned()));
        }
        if let Some(grant) = grant {
            headers.push(("authorization", format!("Bearer {}", grant.expose())));
        }
        let request = Request {
            method: Method::Post,
            target: path.to_owned(),
            headers,
            body: body.unwrap_or_default(),
        };
        let response = self.transport.send(request).await.map_err(|_| {
            tracing::debug!(path, "the site did not answer");
            MembershipError::SiteUnavailable
        })?;
        if response.body.len() > SITE_LIMIT {
            tracing::debug!(path, "the site's answer was too large to be the site's");
            return Err(MembershipError::SiteUnavailable);
        }
        if response.status != 200 {
            tracing::debug!(path, status = response.status, "the site refused a request");
        }
        let retry_after = response
            .headers
            .iter()
            .find(|(name, _)| name.eq_ignore_ascii_case("retry-after"))
            .map(|(_, value)| value.trim())
            .filter(|value| !value.is_empty() && value.bytes().all(|b| b.is_ascii_digit()))
            .map(|seconds| {
                seconds
                    .parse::<u64>()
                    .map_or(3600, |seconds| seconds.min(3600))
            });
        Ok(Reply {
            status: response.status,
            retry_after,
            body: Zeroizing::new(response.body),
        })
    }

    async fn start(&self, library: LibraryId, label: &str) -> Result<Started, MembershipError> {
        #[derive(Deserialize)]
        struct Answer {
            device_code: String,
            user_code: String,
            verification_uri: String,
            expires_in: u64,
            interval: Option<u64>,
        }
        let body = serde_json::to_vec(&serde_json::json!({
            "library_id": library.to_hex(),
            "label": label,
        }))
        .expect("a link's start serialises");
        let reply = self.post(&self.api.start, Some(body), None).await?;
        if reply.status != 200 {
            return Err(reply.refusal(false));
        }
        let answer: Answer = reply.json()?;
        let device_code = Zeroizing::new(answer.device_code);
        let user_code_ok = !answer.user_code.is_empty()
            && answer.user_code.len() <= 16
            && answer
                .user_code
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'-');
        if !plain(&device_code, 512) || !user_code_ok || !self.ours(&answer.verification_uri) {
            tracing::debug!("the site's link answer was not what this version reads");
            return Err(MembershipError::SiteUnavailable);
        }
        Ok(Started {
            device_code,
            user_code: answer.user_code,
            verification_uri: answer.verification_uri,
            expires_in: answer.expires_in.clamp(1, 3600),
            interval: answer.interval.unwrap_or(5).clamp(1, 60),
        })
    }

    /// Whether `uri` is a page of this site, which the application opens in the user's browser.
    fn ours(&self, uri: &str) -> bool {
        plain(uri, 2048)
            && (uri == self.origin
                || uri
                    .strip_prefix(&self.origin)
                    .is_some_and(|rest| rest.starts_with('/')))
    }

    async fn poll(&self, device_code: &str, library: LibraryId) -> Result<Polled, MembershipError> {
        #[derive(Deserialize)]
        struct Answer {
            grant: String,
            library_id: String,
            token_type: String,
        }
        let body = serde_json::to_vec(&serde_json::json!({ "device_code": device_code }))
            .expect("a poll serialises");
        let reply = self.post(&self.api.poll, Some(body), None).await?;
        if reply.status == 200 {
            let answer: Answer = reply.json()?;
            let grant = Grant::new(answer.grant);
            if answer.token_type != self.api.grant_type
                || !plain(grant.expose(), 512)
                || LibraryId::from_hex(&answer.library_id) != Some(library)
            {
                tracing::debug!("the site's grant was not one this version takes");
                return Err(MembershipError::SiteUnavailable);
            }
            return Ok(Polled::Granted(grant));
        }
        Ok(match (reply.status, reply.code().as_deref()) {
            (400, Some("authorization_pending")) => Polled::Pending,
            (400, Some("slow_down")) => Polled::SlowDown,
            (400, Some("access_denied")) => Polled::Denied,
            (400, Some("expired_token")) => Polled::Expired,
            (400, Some("invalid_grant")) => Polled::Lost,
            (429, _) => Polled::Busy(reply.retry_after.unwrap_or(60)),
            _ => return Err(reply.refusal(false)),
        })
    }

    /// A fresh token for `library`, to be used at once.
    async fn token(
        &self,
        grant: &Grant,
        library: LibraryId,
    ) -> Result<Zeroizing<String>, MembershipError> {
        #[derive(Deserialize)]
        struct Answer {
            token: String,
            library_id: String,
        }
        let reply = self.post(&self.api.entitlement, None, Some(grant)).await?;
        if reply.status != 200 {
            return Err(reply.refusal(true));
        }
        let answer: Answer = reply.json()?;
        let token = Zeroizing::new(answer.token);
        if !plain(&token, 4096) || LibraryId::from_hex(&answer.library_id) != Some(library) {
            tracing::debug!("the site's token was not one this version takes");
            return Err(MembershipError::SiteUnavailable);
        }
        Ok(token)
    }
}

struct Reply {
    status: u16,
    retry_after: Option<u64>,
    body: Zeroizing<Vec<u8>>,
}

impl Reply {
    /// The site's name for a refusal, where it gave one this version shows.
    fn code(&self) -> Option<String> {
        #[derive(Deserialize)]
        struct Refusal {
            error: String,
        }
        let code = serde_json::from_slice::<Refusal>(&self.body).ok()?.error;
        let shown = !code.is_empty()
            && code.len() <= 40
            && code
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_');
        shown.then_some(code)
    }

    fn json<A: for<'de> Deserialize<'de>>(&self) -> Result<A, MembershipError> {
        serde_json::from_slice(&self.body).map_err(|_| {
            tracing::debug!("the site's answer was not what this version reads");
            MembershipError::SiteUnavailable
        })
    }

    /// What a refusal the step does not handle itself means; `presents_grant` for the one step
    /// that presents the grant, where 401 says it is revoked.
    fn refusal(&self, presents_grant: bool) -> MembershipError {
        match (self.status, self.code().as_deref()) {
            (429, _) => MembershipError::SiteBusy {
                retry_after: self.retry_after.unwrap_or(60),
            },
            (503, Some("busy")) => MembershipError::SiteBusy {
                retry_after: self.retry_after.unwrap_or(1),
            },
            (401, _) if presents_grant => MembershipError::LinkRevoked,
            (500.., _) => MembershipError::SiteUnavailable,
            (status, code) => MembershipError::SiteRefused {
                code: code.map_or_else(|| format!("status {status}"), str::to_owned),
            },
        }
    }
}

/// Text the site sends that this device keeps or shows: printable ASCII, of a sane length.
fn plain(text: &str, max: usize) -> bool {
    !text.is_empty() && text.len() <= max && text.bytes().all(|b| b.is_ascii_graphic())
}

struct Started {
    device_code: Zeroizing<String>,
    user_code: String,
    verification_uri: String,
    expires_in: u64,
    interval: u64,
}

enum Polled {
    Pending,
    SlowDown,
    Busy(u64),
    Granted(Grant),
    Denied,
    Expired,
    Lost,
}

/// A device's name as a site takes it: 1 to 64 characters after trimming, none of them a
/// control character or an invisible one.
fn site_label(label: &str) -> Result<String, MembershipError> {
    let label = label.trim();
    let count = label.chars().count();
    let invisible = |c: char| {
        c.is_control()
            || matches!(
                c,
                '\u{200b}'..='\u{200f}'
                    | '\u{2028}'..='\u{202e}'
                    | '\u{2060}'..='\u{206f}'
                    | '\u{feff}'
                    | '\u{fff9}'..='\u{fffb}'
            )
    };
    if count == 0 || count > 64 || label.chars().any(invisible) {
        return Err(MembershipError::Label);
    }
    Ok(label.to_owned())
}

/// What the user needs to confirm a link on the site. `Debug` hides the code: whoever reads it in
/// a log while it lasts could confirm the link in the user's place.
#[derive(Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct LinkStarted {
    /// The code to type on the site, like `BCDF-GHJK`. Show it.
    pub user_code: String,
    /// Where to type it, a page of the site: open it in the user's browser, or show it.
    pub verification_uri: String,
    /// Seconds of the site's until the code expires.
    pub expires_in: u64,
}

impl fmt::Debug for LinkStarted {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LinkStarted")
            .field("user_code", &"..")
            .field("verification_uri", &self.verification_uri)
            .field("expires_in", &self.expires_in)
            .finish()
    }
}

/// Where a link stands after one poll of the site.
#[derive(Debug)]
#[non_exhaustive]
pub enum LinkPolled {
    /// The user has not answered yet: poll again.
    Pending,
    /// Confirmed, and the library linked syncs with a token the grant fetched: made, made anew,
    /// or already syncing. The device's identity, whose recovery code to show as after a create.
    Linked(Box<Identity>),
    /// The code expired before the user confirmed it: start again.
    Expired,
    /// The user said on the site that they did not start this: stop.
    Denied,
}

/// The device's link to a hosted site, for a status.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct LinkStatus {
    /// The site's origin.
    pub site: String,
    pub stage: LinkStage,
    /// A remake through the site ([`Library::start_remake_link`]) was started and nothing carries
    /// it on: its code expired, or a restart forgot it, confirmed or not. Starting it again asks
    /// the user to confirm again, and makes the same library; [`Library::abandon_link`] drops it.
    pub remake_waiting: bool,
}

/// Where the device's link to a hosted site stands. `Debug` hides the code, as that of
/// [`LinkStarted`] does.
#[derive(Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum LinkStage {
    /// A code waits for the user on the site: show it again, and keep polling.
    Waiting {
        user_code: String,
        verification_uri: String,
        expires_at: SystemTime,
    },
    /// The user confirmed and the grant is held, but the library it was given for does not sync
    /// yet: [`Library::poll_link`] finishes it, also after a restart for a plain link.
    Confirmed,
    /// The library syncs, and the device holds the site's grant: [`Library::renew_by_link`]
    /// works.
    Linked,
    /// The device holds no grant for its link: one was started and not confirmed while this
    /// library waited (the code expired, was refused, or a restart forgot it, since the polling
    /// code lives in memory only), or the library moved to one made anew, which a link made for
    /// the old library does not cover. [`Library::start_link`] links it again, for the same
    /// library.
    Unfinished,
    /// The site answered that it no longer accepts the device's grant, which is forgotten: link
    /// again, or abandon the link.
    Revoked,
}

impl fmt::Debug for LinkStage {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            LinkStage::Waiting {
                user_code: _,
                verification_uri,
                expires_at,
            } => f
                .debug_struct("Waiting")
                .field("user_code", &"..")
                .field("verification_uri", verification_uri)
                .field("expires_at", expires_at)
                .finish(),
            LinkStage::Confirmed => f.write_str("Confirmed"),
            LinkStage::Linked => f.write_str("Linked"),
            LinkStage::Unfinished => f.write_str("Unfinished"),
            LinkStage::Revoked => f.write_str("Revoked"),
        }
    }
}

/// What abandoning a link left behind.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct LinkAbandoned {
    /// Whether the user had confirmed the link, as far as the device knows: it held the site's
    /// grant. The site keeps listing the grant, and the library stays paid for by the
    /// subscription chosen, until undone there. False for a link confirmed on the site whose
    /// grant never reached the device, which the site lists all the same.
    pub was_confirmed: bool,
    /// The origin of the site a link under way was at: one dropped, or one never finished
    /// ([`LinkStage::Unfinished`]), which the user may have confirmed on the site, so point them
    /// to it. `None` when no link was under way, also for a library linked, which abandoning
    /// leaves as it was.
    pub site: Option<String>,
    /// The link forgotten was one the site had stopped accepting, so nothing of it is left there
    /// to undo.
    pub revoked: bool,
}

/// A link being confirmed. In memory only: a restart forgets it, and the user starts again.
pub(crate) struct PendingLink {
    site: String,
    server: String,
    library: LibraryId,
    /// For a link to a library this one moves to: the library the caller saw this one sync with.
    /// Only such a link finishes a remake, and only from that library.
    moving_from: Option<LibraryId>,
    /// The user chose to give up what only the library moved from has.
    discard: bool,
    device_code: Zeroizing<String>,
    interval: Duration,
    slow_down: Duration,
    next: Instant,
    expires: Instant,
    /// A grant the site gave that could not be stored yet: the next poll stores it rather than
    /// ask the site, which gives it only once.
    granted: Option<Grant>,
    grant_stored: bool,
}

impl fmt::Debug for PendingLink {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PendingLink")
            .field("site", &self.site)
            .field("library", &self.library)
            .field("moving_from", &self.moving_from)
            .finish_non_exhaustive()
    }
}

impl PendingLink {
    /// A code still waiting for the user, or a grant the site gave.
    fn under_way(&self) -> bool {
        self.granted.is_some() || Instant::now() < self.expires
    }
}

/// The abandons waiting for the link a poll holds, and the wake that ends the poll's wait for its
/// next turn.
#[derive(Debug, Default)]
pub(crate) struct Abandoning {
    waiting: AtomicUsize,
    wake: tokio::sync::Notify,
}

/// One abandon counted as waiting, until it holds the link or is dropped.
struct Waiting<'a>(&'a AtomicUsize);

impl Drop for Waiting<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

impl Abandoning {
    fn begin(&self) -> Waiting<'_> {
        self.waiting.fetch_add(1, Ordering::SeqCst);
        self.wake.notify_waiters();
        Waiting(&self.waiting)
    }

    /// Waits until `deadline`; false where an abandon came first.
    async fn wait_until(&self, deadline: Instant) -> bool {
        let woken = self.wake.notified();
        tokio::pin!(woken);
        woken.as_mut().enable();
        if self.waiting.load(Ordering::SeqCst) > 0 {
            return false;
        }
        tokio::time::timeout_at(deadline, woken).await.is_err()
    }
}

/// What a status shows of a link being confirmed, kept apart so that a status never waits on a
/// poll.
#[derive(Clone)]
pub(crate) struct Shown {
    site: String,
    library: LibraryId,
    user_code: String,
    verification_uri: String,
    expires_at: SystemTime,
    expires: Instant,
    granted: bool,
}

impl fmt::Debug for Shown {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Shown")
            .field("site", &self.site)
            .field("library", &self.library)
            .field("user_code", &"..")
            .field("verification_uri", &self.verification_uri)
            .field("expires_at", &self.expires_at)
            .field("granted", &self.granted)
            .finish_non_exhaustive()
    }
}

impl<H: Hooks> Library<H> {
    /// Starts linking this library to a subscription on `site`, for the server called `server`
    /// in the store, as [`Library::create`] calls it. Show the user [`LinkStarted::user_code`]
    /// and open, or show, [`LinkStarted::verification_uri`]; then call [`Library::poll_link`]
    /// until it answers anything but [`LinkPolled::Pending`]. `label` is the device's name as the
    /// site lists it.
    ///
    /// While sync is off, the credentials of a library to create are stored first, with the
    /// link, so that starting again, after a lost answer or an expired code, links the same
    /// library. A library that syncs with `server` is linked as it is, as after the site stopped
    /// accepting its earlier link; one that syncs with another server is
    /// [`MembershipError::AlreadySyncs`]. [`MembershipError::LinkUnderWay`] while a code waits
    /// for the user or a confirmed link's grant is held and sync is not on yet: poll it, or
    /// abandon it ([`Library::abandon_link`]). Waits for a poll in progress, which may wait as
    /// long as the site asks between polls, an hour at most.
    pub async fn start_link<T: Transport, S: CredentialStore>(
        &self,
        site: &HostedSite<T>,
        server: &str,
        store: &S,
        label: &str,
    ) -> Result<LinkStarted, MembershipError> {
        let label = site_label(label)?;
        let mut link = self.link.lock().await;
        if link.as_ref().is_some_and(PendingLink::under_way) {
            return Err(MembershipError::LinkUnderWay);
        }
        *link = None;
        self.show(None);
        let library = {
            let _turn = self.turn.lock().await;
            let _lock = self.membership_lock()?;
            let mut conn = self.connect().await.map_err(MembershipError::Database)?;
            if self.installed(&mut conn).await? {
                let identity = store
                    .load()
                    .await
                    .map_err(MembershipError::Store)?
                    .ok_or(MembershipError::NoIdentity)?;
                if identity.server != server {
                    return Err(MembershipError::AlreadySyncs);
                }
                identity.credentials.library_id()
            } else {
                self.check_registration_schema(&mut conn).await?;
                drop_next(store).await?;
                let stored = store.load().await.map_err(MembershipError::Store)?;
                if let Some(stored) = &stored {
                    if stored.registration != Registration::Pending {
                        return Err(MembershipError::LeftOver);
                    }
                    if stored.link.as_ref().is_some_and(|l| l.grant.is_some()) {
                        return Err(MembershipError::LinkUnderWay);
                    }
                }
                let reused = stored
                    .filter(|stored| stored.purpose == Purpose::Create && stored.server == server);
                let mut identity = match reused {
                    Some(stored) => stored,
                    None => Identity::new(
                        Credentials::for_new_library().map_err(MembershipError::Client)?,
                        server,
                        Purpose::Create,
                    ),
                };
                identity.link = Some(Link::at(site.origin()));
                keep(store, &identity).await?;
                identity.credentials.library_id()
            }
        };
        self.begin(&mut link, site, server, library, &label, None)
            .await
    }

    /// Starts making this linked library anew through its site, for a library its server
    /// deleted or that its devices leave for another, as [`Library::remake`] does with a token:
    /// a new library is linked to a subscription the user confirms on `site`, and once they
    /// confirm, [`Library::poll_link`] makes it on the same server with a token the site's grant
    /// fetches, and moves this library to it. The other devices follow it ([`Library::follow`]).
    /// A link's tokens are for the library it was made for, so the old link cannot make the new
    /// library.
    ///
    /// What only the old library's server holds is looked for as by [`Library::remake`], through
    /// `from` and in `files`: files this device does not hold, and changes of other devices it has
    /// not read. Where there is any, or it cannot be told, this returns
    /// [`MembershipError::WouldLose`] or [`MembershipError::NotChecked`] and nothing is changed;
    /// `force` does not give it up, and
    /// [`start_remake_link_and_discard`](Library::start_remake_link_and_discard) does. It is looked
    /// for again as the library moves, by [`Library::poll_link`]. The old recovery code,
    /// or a device still on the old library, can still reach what was left there while the server
    /// keeps it, so have the user save that code first
    /// ([`Credentials::recovery_code`]): the move replaces it.
    ///
    /// `seen` is the library the caller saw this one sync with, and `from` reaches its server,
    /// which is asked first whether it still serves it, unless `force`, as [`Library::remake`]
    /// asks. The new library's credentials are stored first, beside the device's own, so that
    /// starting again, after an expired code, a restart or a failure, links and makes the same
    /// library. Once confirmed, the link stays under way until the library is made or the link
    /// abandoned, and only a poll of it makes the library: not a poll with no link under way, nor
    /// a link started later for this library. It moves this library only while it syncs with
    /// `seen` ([`MembershipError::LibraryChanged`]). [`MembershipError::NotLinked`] where this
    /// library has no link: remake it with a token instead.
    #[allow(clippy::too_many_arguments)]
    pub async fn start_remake_link<T: Transport, U: Transport, S: CredentialStore, F: FileStore>(
        &self,
        site: &HostedSite<T>,
        from: &U,
        store: &S,
        files: &F,
        seen: LibraryId,
        force: bool,
        label: &str,
        now: impl Fn() -> u64 + Sync,
    ) -> Result<LinkStarted, MembershipError> {
        let losses = Losses::Refuse { from, files };
        self.start_remake_with(site, from, store, losses, seen, force, label, &now)
            .await
    }

    /// [`Library::start_remake_link`] without looking at what is lost, then or as the library
    /// moves, as [`Library::remake_and_discard`] is of [`Library::remake`]. Only for a user who was
    /// told so and chose it.
    #[allow(clippy::too_many_arguments)]
    pub async fn start_remake_link_and_discard<T: Transport, U: Transport, S: CredentialStore>(
        &self,
        site: &HostedSite<T>,
        from: &U,
        store: &S,
        seen: LibraryId,
        force: bool,
        label: &str,
        now: impl Fn() -> u64 + Sync,
    ) -> Result<LinkStarted, MembershipError> {
        let losses = Losses::<U, ()>::Discard;
        self.start_remake_with(site, from, store, losses, seen, force, label, &now)
            .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn start_remake_with<T: Transport, U: Transport, S: CredentialStore, F: FileStore>(
        &self,
        site: &HostedSite<T>,
        from: &U,
        store: &S,
        losses: Losses<'_, U, F>,
        seen: LibraryId,
        force: bool,
        label: &str,
        now: &(impl Fn() -> u64 + Sync),
    ) -> Result<LinkStarted, MembershipError> {
        let discard = matches!(losses, Losses::Discard);
        let label = site_label(label)?;
        let mut link = self.link.lock().await;
        if link.as_ref().is_some_and(PendingLink::under_way) {
            return Err(MembershipError::LinkUnderWay);
        }
        *link = None;
        self.show(None);
        let (server, library) = {
            let _turn = self.turn.lock().await;
            let _lock = self.membership_lock()?;
            let mut conn = self.connect().await.map_err(MembershipError::Database)?;
            let current = self.moving_from(&mut conn, store, seen).await?;
            if current.link.is_none() {
                return Err(MembershipError::NotLinked);
            }
            if !force {
                still_served(from, &current, now).await?;
            }
            let server = current.server.clone();
            let stored = store.load_next().await.map_err(MembershipError::Store)?;
            let library = |identity: &Identity| identity.credentials.library_id();
            let to = stored.as_ref().map(library);
            self.may_move(&mut conn, losses, &current, to, now).await?;
            match stored {
                Some(mut stored)
                    if stored.purpose == Purpose::Create
                        && stored.server == server
                        && library(&stored) != seen =>
                {
                    if stored.link.as_ref().map(|l| l.site.as_str()) != Some(site.origin()) {
                        stored.link = Some(Link::at(site.origin()));
                        keep_next(store, &stored).await?;
                    }
                    (server, library(&stored))
                }
                Some(stored)
                    if stored.purpose == Purpose::Create
                        && library(&stored) != seen
                        && (stored.create_sent || stored.registration != Registration::Pending) =>
                {
                    return Err(MembershipError::RemakeUnfinished);
                }
                _ => {
                    drop_next(store).await?;
                    let mut identity = Identity::new(
                        Credentials::for_new_library().map_err(MembershipError::Client)?,
                        server.clone(),
                        Purpose::Create,
                    );
                    identity.link = Some(Link::at(site.origin()));
                    keep_next(store, &identity).await?;
                    (server, library(&identity))
                }
            }
        };
        let moving = Some((seen, discard));
        self.begin(&mut link, site, &server, library, &label, moving)
            .await
    }

    /// Asks the site for a code for `library` and keeps the link under way; `moving` for a remake,
    /// with the library moved from and whether what only it has is given up.
    async fn begin<T: Transport>(
        &self,
        link: &mut Option<PendingLink>,
        site: &HostedSite<T>,
        server: &str,
        library: LibraryId,
        label: &str,
        moving: Option<(LibraryId, bool)>,
    ) -> Result<LinkStarted, MembershipError> {
        let started = site.start(library, label).await?;
        let now = Instant::now();
        let lasts = site.seconds(started.expires_in);
        let interval = site.seconds(started.interval);
        *link = Some(PendingLink {
            site: site.origin().to_owned(),
            server: server.to_owned(),
            library,
            moving_from: moving.map(|(from, _)| from),
            discard: moving.is_some_and(|(_, discard)| discard),
            device_code: started.device_code,
            interval,
            slow_down: site.seconds(SLOW_DOWN),
            next: now + interval,
            expires: now + lasts,
            granted: None,
            grant_stored: false,
        });
        self.show(Some(Shown {
            site: site.origin().to_owned(),
            library,
            user_code: started.user_code.clone(),
            verification_uri: started.verification_uri.clone(),
            expires_at: SystemTime::now() + lasts,
            expires: now + lasts,
            granted: false,
        }));
        Ok(LinkStarted {
            user_code: started.user_code,
            verification_uri: started.verification_uri,
            expires_in: started.expires_in,
        })
    }

    /// Asks the site once whether the user confirmed the link [`Library::start_link`] or
    /// [`Library::start_remake_link`] began, first waiting out the interval the site asked for,
    /// so that an application may call it in a loop. Confirmed, it stores the site's grant with
    /// the identity it was given for, fetches a token with it and makes the library, through
    /// `transport`, which reaches the server: a create for a plain link, a remake and move for a
    /// remake's ([`LinkPolled::Linked`]).
    ///
    /// Before it moves a library, it looks again for what only the library left has, through
    /// `transport`, as that is on the same server, and in `files`, the store [`Library::upload`]
    /// takes or `&()` for an application that keeps no files, unless the link was started with
    /// [`Library::start_remake_link_and_discard`]: [`MembershipError::WouldLose`] and
    /// [`MembershipError::NotChecked`] keep the link and its grant, so sync and fetch, then poll
    /// again. For a plain link `files` is not looked at.
    ///
    /// Safe to repeat after any failure: one while polling keeps the link, and one after the
    /// grant is stored is finished by calling again: a plain link also after a restart, from the
    /// grant stored; a remake only by its own link under way, which is kept, with its grant, until
    /// the library is made, so that after a restart it is started again. With no link under way
    /// and no grant stored, [`MembershipError::NotLinked`]; [`MembershipError::LinkLost`] where
    /// the site no longer knows the link, or the identity it was started for is gone;
    /// [`MembershipError::OtherSite`] where `site` is not the link's.
    pub async fn poll_link<T: Transport, U: Transport, S: CredentialStore, F: FileStore>(
        &self,
        site: &HostedSite<T>,
        transport: &U,
        store: &S,
        files: &F,
        now: impl Fn() -> u64 + Sync,
    ) -> Result<LinkPolled, MembershipError> {
        let mut link = self.link.lock().await;
        let Some(pending) = link.as_mut() else {
            drop(link);
            return self.finish_link(site, transport, store, &now).await;
        };
        if pending.site != site.origin() {
            return Err(MembershipError::OtherSite);
        }
        if pending.granted.is_none() {
            if Instant::now() < pending.expires
                && !self
                    .abandoning
                    .wait_until(pending.next.min(pending.expires))
                    .await
            {
                return Ok(LinkPolled::Pending);
            }
            if Instant::now() >= pending.expires {
                *link = None;
                self.show(None);
                return Ok(LinkPolled::Expired);
            }
            let polled = site.poll(&pending.device_code, pending.library).await;
            pending.next = Instant::now() + pending.interval;
            match polled? {
                Polled::Pending => return Ok(LinkPolled::Pending),
                Polled::SlowDown => {
                    pending.interval += pending.slow_down;
                    pending.next = Instant::now() + pending.interval;
                    return Ok(LinkPolled::Pending);
                }
                Polled::Busy(retry_after) => {
                    pending.next = Instant::now() + pending.interval.max(site.seconds(retry_after));
                    return Ok(LinkPolled::Pending);
                }
                Polled::Denied => {
                    *link = None;
                    self.show(None);
                    return Ok(LinkPolled::Denied);
                }
                Polled::Expired => {
                    *link = None;
                    self.show(None);
                    return Ok(LinkPolled::Expired);
                }
                Polled::Lost => {
                    *link = None;
                    self.show(None);
                    return Err(MembershipError::LinkLost);
                }
                Polled::Granted(grant) => {
                    pending.granted = Some(grant);
                    self.show_granted();
                }
            }
        }
        let (server, library, moving_from) =
            (pending.server.clone(), pending.library, pending.moving_from);
        if !pending.grant_stored
            && let Some(grant) = pending.granted.clone()
        {
            let stored = self
                .store_grant(store, site.origin(), &server, library, grant, moving_from)
                .await;
            if let Err(MembershipError::LinkLost) = stored {
                *link = None;
                self.show(None);
                return Err(MembershipError::LinkLost);
            }
            stored?;
            pending.grant_stored = true;
        }
        if let Some(seen) = moving_from {
            let from = transport;
            let losses = match pending.discard {
                true => Losses::Discard,
                false => Losses::Refuse { from, files },
            };
            let finished = self
                .finish_remake(site, transport, store, losses, library, seen, &now)
                .await;
            // Kept, with its grant, until the library is made: a poll after a failure tries
            // again, and nothing else finishes a remake.
            if matches!(
                finished,
                Ok(_)
                    | Err(MembershipError::LinkLost
                        | MembershipError::LibraryChanged
                        | MembershipError::LinkRevoked)
            ) {
                *link = None;
                self.show(None);
            }
            return finished;
        }
        *link = None;
        self.show(None);
        drop(link);
        self.finish_link(site, transport, store, &now).await
    }

    /// Whether the site gave a grant that could not be stored yet, as while the keychain was
    /// locked: it lives in memory only and the site never gives it again, so keep calling
    /// [`Library::poll_link`], which stores it, rather than give up or exit. Waits for a poll in
    /// progress, which may wait as long as the site asks between polls, an hour at most.
    pub async fn grant_waiting(&self) -> bool {
        self.link
            .lock()
            .await
            .as_ref()
            .is_some_and(|link| link.granted.is_some() && !link.grant_stored)
    }

    /// The device's link to a hosted site, if it has one or one is under way: the site, and
    /// where the link stands. `None` when nothing is linked. Never waits for a poll in progress,
    /// and uses [`CredentialStore::peek`] and [`CredentialStore::peek_next`] so a store
    /// can answer without asking a keychain. A failure to read either identity is
    /// [`MembershipError::Store`], since a pending link can belong to either one.
    pub async fn link_status<S: CredentialStore>(
        &self,
        store: &S,
    ) -> Result<Option<LinkStatus>, MembershipError> {
        let Some(own) = store.peek().await.map_err(MembershipError::Store)? else {
            return Ok(None);
        };
        let next = store.peek_next().await.map_err(MembershipError::Store)?;
        let shown = self
            .shown
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone();
        // A link for a library this one moves to shows as this library's.
        if let Some(shown) = shown.filter(|shown| {
            shown.library == own.library
                || next.as_ref().is_some_and(|n| n.library == shown.library)
        }) {
            let stage = if shown.granted {
                Some(LinkStage::Confirmed)
            } else if Instant::now() < shown.expires {
                Some(LinkStage::Waiting {
                    user_code: shown.user_code,
                    verification_uri: shown.verification_uri,
                    expires_at: shown.expires_at,
                })
            } else {
                None
            };
            if let Some(stage) = stage {
                return Ok(Some(LinkStatus {
                    site: shown.site,
                    stage,
                    remake_waiting: false,
                }));
            }
        }
        let Some(link) = own.link else {
            return Ok(None);
        };
        let mut conn = self.connect().await.map_err(MembershipError::Database)?;
        let installed = self.installed(&mut conn).await?;
        let stage = match (link.revoked, link.granted, installed) {
            (true, _, _) => LinkStage::Revoked,
            (false, true, true) => LinkStage::Linked,
            (false, true, false) => LinkStage::Confirmed,
            (false, false, _) => LinkStage::Unfinished,
        };
        Ok(Some(LinkStatus {
            site: link.site,
            stage,
            remake_waiting: next
                .is_some_and(|next| next.purpose == Purpose::Create && next.link.is_some()),
        }))
    }

    /// Drops a link under way: the code waiting for the user, and a grant held in memory. While
    /// sync is off it also forgets the credentials the link stored, with any grant stored with
    /// them, so that the next link is for a new library. Nothing is sent to the site, which has
    /// no way to be told: a link the user confirmed stays listed there, and the library paid for
    /// by the subscription chosen, until undone there ([`LinkAbandoned::was_confirmed`]).
    ///
    /// While sync is on, a link that holds no grant, or one the site revoked, is forgotten and
    /// the library kept; a link that works is kept. A remake under way through the site comes to
    /// nothing: its new library's credentials go, with their grant, unless a create went out with
    /// them ([`Identity::create_sent`]), when they stay, without the link, since the library may
    /// exist, for the same library the next time. Credentials the server registered are left as
    /// they are, link and grant included: the library is made, and the move to it is finished
    /// ([`Library::finish_move`]) or made again. Takes the turn and the sync lock, and wakes a
    /// poll waiting for its next turn, which answers [`LinkPolled::Pending`] without asking.
    pub async fn abandon_link<S: CredentialStore>(
        &self,
        store: &S,
    ) -> Result<LinkAbandoned, MembershipError> {
        let waiting = self.abandoning.begin();
        let mut link = self.link.lock().await;
        drop(waiting);
        let _turn = self.turn.lock().await;
        let _lock = self.membership_lock()?;
        let mut conn = self.connect().await.map_err(MembershipError::Database)?;
        let installed = self.installed(&mut conn).await?;
        let remade = if installed {
            self.abandon_remake(store, link.as_ref()).await?
        } else {
            None
        };
        let mut dropped = None;
        let mut kept = None;
        let mut revoked = false;
        match store.load().await.map_err(MembershipError::Store)? {
            Some(identity) if !installed && identity.registration == Registration::Pending => {
                if let Some(at) = identity.link {
                    revoked = at.revoked;
                    store.remove().await.map_err(MembershipError::Store)?;
                    if store
                        .load()
                        .await
                        .map_err(MembershipError::Store)?
                        .is_some()
                    {
                        return Err(MembershipError::NotRemoved);
                    }
                    dropped = Some((at.site, at.grant.is_some()));
                }
            }
            Some(mut identity) if installed => {
                if let Some(at) = identity.link.take_if(|at| at.revoked || at.grant.is_none()) {
                    revoked = at.revoked;
                    kept = Some(at.site);
                    keep(store, &identity).await?;
                }
            }
            Some(identity) => kept = identity.link.map(|at| at.site),
            None => {}
        }
        let pending = link.take();
        self.show(None);
        let was_confirmed = pending.as_ref().is_some_and(|l| l.granted.is_some())
            || dropped.as_ref().is_some_and(|(_, granted)| *granted)
            || remade.is_some();
        let site = pending
            .map(|l| l.site)
            .or(dropped.map(|(site, _)| site))
            .or(remade)
            .or(kept);
        Ok(LinkAbandoned {
            was_confirmed,
            site,
            revoked,
        })
    }

    /// Drops what a remake through the site stored, so that nothing more comes of it; the site
    /// of a remake the user confirmed.
    async fn abandon_remake<S: CredentialStore>(
        &self,
        store: &S,
        pending: Option<&PendingLink>,
    ) -> Result<Option<String>, MembershipError> {
        let Some(mut next) = store
            .load_next()
            .await
            .map_err(MembershipError::Store)?
            .filter(|next| next.purpose == Purpose::Create && next.link.is_some())
        else {
            return Ok(None);
        };
        if next.registration != Registration::Pending {
            return Ok(None);
        }
        let library = next.credentials.library_id();
        let pending = pending.filter(|p| p.moving_from.is_some() && p.library == library);
        let at = next.link.take().expect("filtered on a link");
        let confirmed = at.grant.is_some() || pending.is_some_and(|p| p.granted.is_some());
        if next.create_sent {
            keep_next(store, &next).await?;
        } else {
            drop_next(store).await?;
        }
        Ok(confirmed.then_some(at.site))
    }

    /// Renews the library through its link: fetches a token with the stored grant and presents
    /// it at once through `transport`, which reaches the server, answering the library's status
    /// after it. [`MembershipError::NotLinked`] where the device holds no grant for the library
    /// it syncs with (renew with a token instead, or link it); [`MembershipError::LinkRevoked`]
    /// where the site no longer accepts it, after which the grant is forgotten and the status says
    /// [`LinkStage::Revoked`], and again, without asking the site, until the library is linked
    /// again or the link abandoned. Takes the turn and the sync lock.
    pub async fn renew_by_link<T: Transport, U: Transport, S: CredentialStore>(
        &self,
        site: &HostedSite<T>,
        transport: &U,
        store: &S,
        now: impl Fn() -> u64 + Sync,
    ) -> Result<LibraryStatus, MembershipError> {
        let _turn = self.turn.lock().await;
        let _lock = self.membership_lock()?;
        let mut conn = self.connect().await.map_err(MembershipError::Database)?;
        if !self.installed(&mut conn).await? {
            return Err(MembershipError::Off);
        }
        let identity = store
            .load()
            .await
            .map_err(MembershipError::Store)?
            .ok_or(MembershipError::NoIdentity)?;
        let Some(at) = identity.link.clone() else {
            return Err(MembershipError::NotLinked);
        };
        if at.revoked {
            return Err(MembershipError::LinkRevoked);
        }
        let Some(grant) = at.grant else {
            return Err(MembershipError::NotLinked);
        };
        if at.site != site.origin() {
            return Err(MembershipError::OtherSite);
        }
        let token = self
            .token_for(site, store, &identity, &grant, false)
            .await?;
        fongo_sync_client::present_entitlement(transport, &identity.credentials, &token, now)
            .await
            .map_err(MembershipError::Client)
    }

    /// Stores `grant` with the identity of `library` on `server` it was given for, under the
    /// turn and the sync lock: the one a move goes to, for a remake's link.
    async fn store_grant<S: CredentialStore>(
        &self,
        store: &S,
        site: &str,
        server: &str,
        library: LibraryId,
        grant: Grant,
        moving_from: Option<LibraryId>,
    ) -> Result<(), MembershipError> {
        let _turn = self.turn.lock().await;
        let _lock = self.membership_lock()?;
        let given = |i: &Identity| i.credentials.library_id() == library && i.server == server;
        let mut found = None;
        if moving_from.is_some() {
            found = store
                .load_next()
                .await
                .map_err(MembershipError::Store)?
                .filter(given);
        }
        let next = found.is_some();
        if !next {
            // A remake's library this one already moved to, as by a remake with a token.
            found = store
                .load()
                .await
                .map_err(MembershipError::Store)?
                .filter(given);
        }
        let mut identity = found.ok_or(MembershipError::LinkLost)?;
        identity.link = Some(Link {
            site: site.to_owned(),
            grant: Some(grant),
            revoked: false,
        });
        match next {
            true => keep_next(store, &identity).await,
            false => keep(store, &identity).await,
        }
    }

    /// Creates the library a stored grant linked, with a token fetched now; or answers its
    /// identity where it already syncs.
    async fn finish_link<T: Transport, U: Transport, S: CredentialStore>(
        &self,
        site: &HostedSite<T>,
        transport: &U,
        store: &S,
        now: &(impl Fn() -> u64 + Sync),
    ) -> Result<LinkPolled, MembershipError> {
        let _turn = self.turn.lock().await;
        let _lock = self.membership_lock()?;
        let mut conn = self.connect().await.map_err(MembershipError::Database)?;
        let identity = store
            .load()
            .await
            .map_err(MembershipError::Store)?
            .ok_or(MembershipError::NotLinked)?;
        let Some(Link {
            site: at,
            grant: Some(grant),
            ..
        }) = identity.link.clone()
        else {
            return Err(MembershipError::NotLinked);
        };
        if at != site.origin() {
            return Err(MembershipError::OtherSite);
        }
        if self.installed(&mut conn).await? {
            return Ok(LinkPolled::Linked(Box::new(identity)));
        }
        if identity.purpose != Purpose::Create {
            return Err(MembershipError::NotLinked);
        }
        self.check_registration_schema(&mut conn).await?;
        let token = self
            .token_for(site, store, &identity, &grant, false)
            .await?;
        let ask = Ask::Create {
            entitlement: Some(&token),
        };
        let made = self
            .register_held(
                &mut conn,
                transport,
                &identity.server,
                store,
                ask,
                None,
                now,
                true,
            )
            .await?;
        Ok(LinkPolled::Linked(Box::new(made)))
    }

    /// Makes `library`, which the remake under way linked, with a token fetched now with the
    /// grant stored with its credentials, and moves this library to it from `seen`.
    #[allow(clippy::too_many_arguments)]
    async fn finish_remake<T: Transport, U: Transport, S: CredentialStore, F: FileStore>(
        &self,
        site: &HostedSite<T>,
        transport: &U,
        store: &S,
        losses: Losses<'_, U, F>,
        library: LibraryId,
        seen: LibraryId,
        now: &(impl Fn() -> u64 + Sync),
    ) -> Result<LinkPolled, MembershipError> {
        let _turn = self.turn.lock().await;
        let _lock = self.membership_lock()?;
        let mut conn = self.connect().await.map_err(MembershipError::Database)?;
        self.check_move(&mut conn).await?;
        let current = store
            .load()
            .await
            .map_err(MembershipError::Store)?
            .ok_or(MembershipError::NoIdentity)?;
        if current.credentials.library_id() == library {
            return Ok(LinkPolled::Linked(Box::new(current)));
        }
        if current.credentials.library_id() != seen {
            return Err(MembershipError::LibraryChanged);
        }
        let next = store
            .load_next()
            .await
            .map_err(MembershipError::Store)?
            .filter(|n| n.credentials.library_id() == library && n.purpose == Purpose::Create)
            .ok_or(MembershipError::LinkLost)?;
        let Some(Link {
            site: at,
            grant: Some(grant),
            ..
        }) = next.link.clone()
        else {
            return Err(MembershipError::LinkLost);
        };
        if at != site.origin() {
            return Err(MembershipError::OtherSite);
        }
        let token = self.token_for(site, store, &next, &grant, true).await?;
        let going = Going::Made {
            entitlement: Some(&token),
        };
        let server = next.server.clone();
        let moved = self
            .move_to(
                &mut conn, transport, &server, store, current, going, losses, now,
            )
            .await?;
        Ok(LinkPolled::Linked(Box::new(moved)))
    }

    /// A token for `identity`'s library; where the site no longer accepts the grant, it is
    /// forgotten and the link marked revoked, under the sync lock the caller holds. `next` for
    /// the identity a move goes to.
    async fn token_for<T: Transport, S: CredentialStore>(
        &self,
        site: &HostedSite<T>,
        store: &S,
        identity: &Identity,
        grant: &Grant,
        next: bool,
    ) -> Result<Zeroizing<String>, MembershipError> {
        match site.token(grant, identity.credentials.library_id()).await {
            Err(MembershipError::LinkRevoked) => {
                let mut revoked = identity.clone();
                revoked.link = Some(Link {
                    site: site.origin().to_owned(),
                    grant: None,
                    revoked: true,
                });
                if next {
                    keep_next(store, &revoked).await?;
                } else {
                    keep(store, &revoked).await?;
                }
                Err(MembershipError::LinkRevoked)
            }
            token => token,
        }
    }

    /// Whether a link is under way in this library, or a poll holds it.
    pub(crate) fn link_under_way(&self) -> bool {
        match self.link.try_lock() {
            Ok(link) => link.as_ref().is_some_and(PendingLink::under_way),
            Err(_) => true,
        }
    }

    pub(crate) async fn installed(
        &self,
        conn: &mut SqliteConnection,
    ) -> Result<bool, MembershipError> {
        match self
            .replica()
            .installed_state(conn)
            .await
            .map_err(MembershipError::Kernel)?
        {
            Installed::Absent => Ok(false),
            Installed::Newer(found) => Err(MembershipError::NewerKernel { found }),
            _ => Ok(true),
        }
    }

    fn show(&self, shown: Option<Shown>) {
        *self
            .shown
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = shown;
    }

    fn show_granted(&self) {
        if let Some(shown) = self
            .shown
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .as_mut()
        {
            shown.granted = true;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_debug_output_of_a_link_under_way_hides_the_code_to_type() {
        let user_code = "BCDF-GHJK".to_owned();
        let verification_uri = "https://site.example/link".to_owned();
        let started = LinkStarted {
            user_code: user_code.clone(),
            verification_uri: verification_uri.clone(),
            expires_in: 600,
        };
        let stage = LinkStage::Waiting {
            user_code: user_code.clone(),
            verification_uri: verification_uri.clone(),
            expires_at: SystemTime::UNIX_EPOCH,
        };
        let shown = Shown {
            site: "https://site.example".to_owned(),
            library: LibraryId([1; 16]),
            user_code,
            verification_uri,
            expires_at: SystemTime::UNIX_EPOCH,
            expires: Instant::now(),
            granted: false,
        };
        for text in [
            format!("{started:?}"),
            format!("{started:#?}"),
            format!("{stage:?}"),
            format!("{stage:#?}"),
            format!("{shown:?}"),
            format!("{shown:#?}"),
        ] {
            assert!(!text.contains("BCDF-GHJK"), "{text}");
            assert!(text.contains("user_code"), "{text}");
            assert!(text.contains("https://site.example/link"), "{text}");
        }
        assert!(format!("{started:?}").contains("expires_in: 600"));
        assert!(format!("{stage:?}").starts_with("Waiting"));
        assert_eq!(format!("{:?}", LinkStage::Linked), "Linked");
    }
}
