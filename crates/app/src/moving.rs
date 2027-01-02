//! Moving a library to a synced library made anew, as when the server deleted the one it synced
//! with: one device makes it ([`Library::remake`]), the others follow it ([`Library::follow`]).

use std::fmt;
use std::sync::atomic::Ordering;

use fongo_sync_client::protocol::LibraryId;
use fongo_sync_client::sqlite::{Error as KernelError, Replica};
use fongo_sync_client::{
    Apply, Checked, Credentials, Error as ClientError, FileStore, Standing, Transport,
};
use sqlx::Connection;
use sqlx::sqlite::SqliteConnection;

use crate::hosted::Link;
use crate::library::{Hooks, Library};
use crate::membership::{
    Ask, CredentialStore, Identity, Looked, Losses, MembershipError, Purpose, Registration,
    ask_server, drop_next, keep_next, losing, refused_for_good, registration_of,
};
use crate::notices::Told;
use crate::round::{SyncError, Synced};
use crate::schedule::{IfDue, Scheduler};

/// A remake as its caller asked for it. `Debug` hides the entitlement.
#[derive(Clone, Copy)]
pub struct Remake<'a> {
    /// The library the caller saw this one sync with: where it syncs with another by the time the
    /// move holds the sync lock, nothing is done ([`MembershipError::LibraryChanged`]).
    pub seen: LibraryId,
    /// The token for a server that creates a library only with one, as [`Library::create`] takes
    /// it.
    pub entitlement: Option<&'a str>,
    /// Makes the library anew even where the server of the library this one syncs with still
    /// serves it to this device. It does not give up what only that server holds:
    /// [`Library::remake`] refuses that all the same, and [`Library::remake_and_discard`] does not.
    pub force: bool,
}

impl fmt::Debug for Remake<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Remake")
            .field("seen", &self.seen)
            .field("entitlement", &self.entitlement.map(|_| ".."))
            .field("force", &self.force)
            .finish()
    }
}

/// What a move goes to.
pub(crate) enum Going<'a> {
    Made { entitlement: Option<&'a str> },
    Following(Box<Credentials>),
}

/// Why a move may commit.
enum Grounds<'a, F> {
    /// Nothing would be given up, with the store asked, which is asked again as the move commits.
    Checked(Checked, Looked<'a, F>),
    /// It committed already, in an earlier call that stopped before its switch.
    Committed,
    /// What would be given up is not looked for.
    Discard,
}

impl<H: Hooks> Library<H> {
    /// Makes a new library on the server `transport` reaches, called `server` in the store, from
    /// this one, which syncs with a library its server deleted or that its devices leave for
    /// another, and moves this one to it, keeping every row's identity; shows the user the new
    /// library's [`Credentials::recovery_code`], with which each other device follows it
    /// ([`Library::follow`]). Leaving and joining would give every row a new identity on each
    /// device, and so a copy of each row from every device that held it; moved so, the devices
    /// keep one copy of each. Every change here is sent to the new library by its first syncs, what
    /// the old library took and what it never did.
    ///
    /// What only the old library's server holds does not move, and its credentials are replaced. So
    /// that is looked for first, through `from`, which reaches that server, and in `files`, the
    /// store [`Library::upload`] takes, or `&()` for an application that keeps no files. Where there
    /// is any, returns [`MembershipError::WouldLose`] with the counts, and nothing is changed, here
    /// or on a server: the device syncs the old library as before. Sync and [`Library::fetch`], then
    /// call again; or tell the user what the counts say and, if they choose to give it up,
    /// [`remake_and_discard`](Library::remake_and_discard). `asked.force` does not say so.
    ///
    /// - `files`: files a row here names that `files` does not hold, which this device let go of
    ///   ([`Library::may_drop`]) or never fetched, whatever other devices there are. A deleted row
    ///   names its files until [`Library::purge`] clears them.
    /// - `unread`: envelopes of the old library's log this device has not read, as
    ///   [`Library::leave`] counts them.
    /// - `changes`: rows that wait for a received value longer than this library's connections store
    ///   (`SQLITE_LIMIT_LENGTH`), which would not reach the new library. A sync on a connection that
    ///   stores it takes it in. Otherwise 0: what was not sent moves with the rest.
    ///
    /// Where the server says that it deleted the library, it has nothing to give up. Where that
    /// cannot be told, [`MembershipError::NotChecked`], and nothing is changed
    /// either: the server could not be asked, removed this device or does not know it, though the
    /// library is still there, has no such library, as another server than the library's has not,
    /// or serves another log than this device read; or the store cannot serve a file now. A removed device registers its stored credentials again first
    /// ([`fongo_sync_client::join_library_with`]), as [`Library::join`] says.
    /// [`fongo_sync_client::check_move`] says what is asked.
    ///
    /// The look is of the moment before the new library is registered. What is written here after
    /// it moves with the rest, and other processes' transfers and syncs are kept out by their locks.
    /// `files` is asked once more for each file a row names as the last step before the move commits,
    /// after the last request and under SQLite's write lock, so that [`FileStore::open`] must not wait
    /// there for this database, as to write to it. Where a file was dropped since the look the move is
    /// refused with [`MembershipError::WouldLose`], and where the store cannot answer with
    /// [`MembershipError::NotChecked`]. The device syncs the old library as before, but the new one
    /// is registered by then, which cannot be taken back: it holds nothing, and its credentials stay
    /// stored, so that this called again, once the file is fetched, moves there.
    ///
    /// What can still be missed is an envelope another device appends to the old library until the
    /// move commits, and after, which that device takes with it when it follows, and a file the
    /// application drops from its store, other than by [`Library::evict`], once that last step has
    /// found it there: drop none until this returns, and after it only as [`Library::may_drop`]
    /// allows in the new library. Nor is a file found that only a row written since the look names,
    /// where no row named any before. While the
    /// old server keeps the library, its recovery code, or a device still on it, can still reach
    /// what was left there. The code goes with the credentials, so have the user save the old one
    /// before the move ([`Credentials::recovery_code`]).
    ///
    /// The new library's server may accept less in one change than the old one did. The move goes
    /// ahead all the same, and where the device holds a longer value, each sync after it receives
    /// but fails with [`ClientError::ChangeTooLarge`], naming the row and the field, and what
    /// waits behind that value is not sent until the user shortens it, here or on another device
    /// whose write arrives. That error says what else clears it, and what does not.
    ///
    /// Unless `asked.force`, the library this one syncs with is asked for its devices first,
    /// through `from`, which reaches its server: the move goes ahead only where the server says
    /// that the library was deleted or is not there, or that it removed this device or does not
    /// know it. Where it answers, it still serves the library, and making it anew would move
    /// this device away from the devices that sync with it, as a second remake would from those
    /// that followed the first ([`MembershipError::StillServed`]).
    ///
    /// Capture must be running so that the move can resend the replica. If
    /// capture was interrupted, [`Library::settle`] can resume it before retrying.
    /// [`Hooks::check_schema`] runs before registration and again before
    /// moving the database. A rejection returns [`MembershipError::Move`]
    /// with [`ClientError::Application`] and preserves any registered destination.
    ///
    /// The new credentials are stored beside the device's own ([`CredentialStore::store_next`])
    /// before the server is asked, and the database is moved ([`fongo_sync_client::move_to_library`])
    /// only once the server registered them; then they become the device's own
    /// ([`CredentialStore::switch_to_next`]). Until the move commits nothing syncs with the new
    /// library: a sync of it before the move would send only what was never sent, and the rows
    /// the old library took would never reach it. A call that stops part-way, as when an answer
    /// is lost, is finished by calling again: it makes the same library and registers nothing
    /// twice. Where it stops after the move committed and before the switch, a sync of the stored
    /// identity finishes it ([`Library::sync_stored`]); a sync with the device's credentials
    /// fails, with [`fongo_sync_client::Error::MovedAway`] or the old library's refusal, and
    /// [`Library::finish_move`] finishes it.
    ///
    /// A library linked to a hosted site ([`Identity::link`]) is made anew only with a token, which
    /// only the site gives: without one, [`MembershipError::EntitlementNeeded`] before anything is
    /// asked or stored. Make it anew through its site instead ([`Library::start_remake_link`]).
    ///
    /// Credentials a remake stored stay while the library they made may exist, once a create went
    /// out with them ([`Identity::create_sent`]): a follow, or a remake on another server, is
    /// refused ([`MembershipError::RemakeUnfinished`]). Credentials stored for a create that never
    /// went out, as when the transport could not connect, and those stored for a follow that a
    /// remake does not take up, go. Where the server refuses for good (the new library deleted or
    /// not there, this device removed or unknown to it, or a device list in the documented form
    /// without this device), the credentials stored go, and calling again makes another library; a
    /// list in any other form is an error, which keeps them. So do credentials whose first create
    /// the server refused for want of an entitlement ([`MembershipError::EntitlementNeeded`],
    /// [`MembershipError::EntitlementRefused`]); once an earlier create went out with them, that
    /// refusal keeps them, since a repeat may meet the entitlement check before the server finds
    /// the library the earlier one made.
    ///
    /// The library is moved in one transaction, which takes the write lock as it begins and holds
    /// it while every change the replica keeps is put in its outbox. Takes the turn and the sync
    /// lock as [`Library::sync`] does, and calls `store` under them. Start the schedule anew
    /// ([`crate::Scheduler::anew`]) once it returns.
    #[allow(clippy::too_many_arguments)]
    pub async fn remake<T: Transport, U: Transport, S: CredentialStore, F: FileStore>(
        &self,
        transport: &T,
        from: &U,
        server: &str,
        store: &S,
        files: &F,
        asked: Remake<'_>,
        now: impl Fn() -> u64 + Sync,
    ) -> Result<Identity, MembershipError> {
        let losses = Losses::Refuse { from, files };
        self.remake_with(transport, from, server, store, losses, asked, &now)
            .await
    }

    /// [`Library::remake`] without looking at what is lost: files only the old library's server
    /// holds, and what this device has not read there, are out of its reach from then on. Only for
    /// a user who was told so and chose it, as after [`MembershipError::WouldLose`] or
    /// [`MembershipError::NotChecked`]. What this device holds, sent or not, moves all the same.
    /// `from` is asked as there whether it still serves the library, unless `asked.force`.
    pub async fn remake_and_discard<T: Transport, U: Transport, S: CredentialStore>(
        &self,
        transport: &T,
        from: &U,
        server: &str,
        store: &S,
        asked: Remake<'_>,
        now: impl Fn() -> u64 + Sync,
    ) -> Result<Identity, MembershipError> {
        let losses = Losses::<U, ()>::Discard;
        self.remake_with(transport, from, server, store, losses, asked, &now)
            .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn remake_with<T: Transport, U: Transport, S: CredentialStore, F: FileStore>(
        &self,
        transport: &T,
        from: &U,
        server: &str,
        store: &S,
        losses: Losses<'_, U, F>,
        asked: Remake<'_>,
        now: &(impl Fn() -> u64 + Sync),
    ) -> Result<Identity, MembershipError> {
        let _turn = self.turn.lock().await;
        let _lock = self.membership_lock()?;
        let mut conn = self.connect().await.map_err(MembershipError::Database)?;
        let current = self.moving_from(&mut conn, store, asked.seen).await?;
        if current.link.is_some() && asked.entitlement.is_none() {
            return Err(MembershipError::EntitlementNeeded);
        }
        if !asked.force {
            still_served(from, &current, now).await?;
        }
        let going = Going::Made {
            entitlement: asked.entitlement,
        };
        self.move_to(
            &mut conn, transport, server, store, current, going, losses, now,
        )
        .await
    }

    /// Moves this library to the one `recovery_code` names, on the server `transport` reaches,
    /// called `server` in the store, which another device made from the library both synced with
    /// ([`Library::remake`]): every row keeps its identity, so the devices keep one copy of each.
    /// Every change here is sent to the new library by its first syncs, what the old library took
    /// and what it never did, but for a value its server finds too long, as after
    /// [`Library::remake`]. What only the old library's server holds is looked for first as there,
    /// through `from`, which reaches that server, and in `files`: where there is any, or it cannot
    /// be told, nothing is changed, and this returns [`MembershipError::WouldLose`] or
    /// [`MembershipError::NotChecked`]. So too, as there, where the application dropped a file before
    /// the move commits, but that this device is registered in the new library by then. Sync the old
    /// library and fetch the files, then call again, or give them up with
    /// [`follow_and_discard`](Library::follow_and_discard).
    /// The old library's recovery code, or a device still on it,
    /// can still reach what was left there while the server keeps it, so have the user save the old
    /// code before this ([`Credentials::recovery_code`]): `recovery_code` is the new library's.
    /// `seen` is the library the caller saw this one sync with, as [`Remake::seen`];
    /// [`MembershipError::AlreadyOn`] where it syncs with the one the code names.
    ///
    /// As [`Library::remake`]: the credentials are stored beside the device's own before the
    /// server is asked, the database moves only once the server registered them, a call that
    /// stops part-way is finished by calling again, and a stop after the move committed by
    /// [`Library::finish_move`]. Start the schedule anew once it returns.
    #[allow(clippy::too_many_arguments)]
    pub async fn follow<T: Transport, U: Transport, S: CredentialStore, F: FileStore>(
        &self,
        transport: &T,
        from: &U,
        server: &str,
        store: &S,
        files: &F,
        seen: LibraryId,
        recovery_code: &str,
        now: impl Fn() -> u64 + Sync,
    ) -> Result<Identity, MembershipError> {
        let losses = Losses::Refuse { from, files };
        self.follow_with(transport, server, store, losses, seen, recovery_code, &now)
            .await
    }

    /// [`Library::follow`] without looking at what is lost, as [`Library::remake_and_discard`] is
    /// of [`Library::remake`]. Asks the old library's server nothing.
    pub async fn follow_and_discard<T: Transport, S: CredentialStore>(
        &self,
        transport: &T,
        server: &str,
        store: &S,
        seen: LibraryId,
        recovery_code: &str,
        now: impl Fn() -> u64 + Sync,
    ) -> Result<Identity, MembershipError> {
        let losses = Losses::<T, ()>::Discard;
        self.follow_with(transport, server, store, losses, seen, recovery_code, &now)
            .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn follow_with<T: Transport, U: Transport, S: CredentialStore, F: FileStore>(
        &self,
        transport: &T,
        server: &str,
        store: &S,
        losses: Losses<'_, U, F>,
        seen: LibraryId,
        recovery_code: &str,
        now: &(impl Fn() -> u64 + Sync),
    ) -> Result<Identity, MembershipError> {
        let fresh =
            Credentials::for_recovery_code(recovery_code).map_err(MembershipError::RecoveryCode)?;
        let _turn = self.turn.lock().await;
        let _lock = self.membership_lock()?;
        let mut conn = self.connect().await.map_err(MembershipError::Database)?;
        let current = self.moving_from(&mut conn, store, seen).await?;
        let going = Going::Following(Box::new(fresh));
        self.move_to(
            &mut conn, transport, server, store, current, going, losses, now,
        )
        .await
    }

    /// Finishes a move that committed and stopped before its switch, which a sync with the
    /// device's credentials says by failing with [`fongo_sync_client::Error::MovedAway`] naming
    /// `to`: the credentials the move stored for `to` become the device's own, and are returned.
    /// Where the database moved to another library, or the credentials stored name another, were
    /// never registered or cannot be read, nothing changes ([`MembershipError::MoveUnfinished`]):
    /// follow `to` with its recovery code, or make it anew again with
    /// [`Library::remake_and_discard`], as what `to` holds cannot be looked for without its
    /// credentials. So too where the database has not moved, though the credentials are registered:
    /// it may have synced since the move looked for what it would lose, so call
    /// [`Library::remake`] or [`Library::follow`] again, which looks again and takes up the same
    /// credentials. A database that never synced the library left keeps no record of it, so a move
    /// from there leaves nothing to tell that it committed, and is refused and asked for again in
    /// the same way. Takes the turn and the sync lock
    /// as [`Library::sync`] does. Start the schedule anew once it returns.
    pub async fn finish_move<S: CredentialStore>(
        &self,
        store: &S,
        to: LibraryId,
    ) -> Result<Identity, MembershipError> {
        let _turn = self.turn.lock().await;
        let _lock = self.membership_lock()?;
        self.finish_move_held(store, to, None).await
    }

    /// Finish the switch under the caller's turn and sync lock; and the move before it, on what was
    /// `checked` since the last sync. Without that, only a move that committed.
    async fn finish_move_held<S: CredentialStore>(
        &self,
        store: &S,
        to: LibraryId,
        checked: Option<Checked>,
    ) -> Result<Identity, MembershipError> {
        let _transfers = self.exclude_transfers()?;
        let mut conn = self.connect().await.map_err(MembershipError::Database)?;
        self.check_move(&mut conn).await?;
        let current = store
            .load()
            .await
            .map_err(MembershipError::Store)?
            .ok_or(MembershipError::NoIdentity)?;
        let from = current.credentials.library_id();
        let next = store.load_next().await.map_err(MembershipError::Store)?;
        let library = |identity: &Identity| identity.credentials.library_id();
        if from == to {
            if next.as_ref().is_some_and(|next| library(next) == to) {
                drop_next(store).await?;
            }
            return Ok(current);
        }
        let Some(next) =
            next.filter(|next| library(next) == to && next.registration != Registration::Pending)
        else {
            return Err(MembershipError::MoveUnfinished);
        };
        // The look the move was made on is as old as the call that stopped: the device may have
        // synced the old library since.
        if checked.is_none() && moved_to(&mut conn, from).await? != Some(to) {
            return Err(MembershipError::MoveUnfinished);
        }
        if self
            .move_once(
                &mut conn,
                self.replica(),
                // Looked for with no store, so nothing of it is to be asked again.
                checked.map(|checked| (checked, Looked::new(&()))),
                from,
                to,
            )
            .await?
            .is_some()
        {
            return Err(MembershipError::MoveUnfinished);
        }
        self.switch(&mut conn, store, &current, next).await
    }

    /// [`Library::sync`] as the device's identity in `store`, whose server `transport` reaches;
    /// for an application that keeps its identity in a [`CredentialStore`], so that a move
    /// stopped before its switch is finished without it. Where the sync is refused with
    /// [`ClientError::MovedAway`], or because the server no longer serves the library to this
    /// device (deleted or not there, the device removed or unknown to it), while `store` holds
    /// credentials registered for another library, the move to it is finished
    /// ([`Library::finish_move`]) and the library moved to synced: [`Synced::moved_to`] names it.
    /// A move that stopped before the database moved is finished so only where it gives nothing up,
    /// looked for again as [`Library::remake`] does, since the device may have synced after the look
    /// that move was made on: in effect where the server says that it deleted the library. Otherwise
    /// the refusal is the sync's and nothing changes: calling [`Library::remake`] or
    /// [`Library::follow`] again says what would be lost, and its twin that ends in `_and_discard`
    /// gives that up.
    /// Where those credentials are for another server, the move is finished and nothing more is
    /// synced; where the sync of the library moved to fails, its error is returned, the move
    /// finished all the same. Use [`Self::sync_stored_with_switch`] to learn of the switch
    /// even in that case. A failure to check for a destination returns [`SyncError::Identity`]
    /// so the scheduler retries. Without a matching registered destination the refusal is
    /// the sync's. Holds the turn and the sync
    /// lock from before reading `store` through any move and the last round, so a leave or a
    /// change of library cannot intervene between choosing the identity and using it.
    ///
    /// `store` is read for every call. In between, the library and its clones keep in memory the
    /// credentials last read, with what they learned of the library's devices, so that a call which
    /// reads the same ones need not ask the server for the device list again. They are dropped by
    /// [`Library::leave`], by a call that finds no identity or cannot read it or that finishes a
    /// move, by a [`Self::sync_stored_if_due`] that finds sync uninstalled or the library changed,
    /// and with the library. What they learned of the devices, public keys alone, the database
    /// keeps as well, so that the first sync after a restart need not ask either; a device that
    /// leaves, moves or joins again learns it afresh.
    pub async fn sync_stored<T: Transport, S: CredentialStore, A: Apply>(
        &self,
        transport: &T,
        store: &S,
        now: impl Fn() -> u64 + Sync,
        apply: &mut A,
    ) -> Result<Synced, SyncError> {
        self.sync_stored_with_switch(transport, store, now, apply, |_| {})
            .await
    }

    /// Runs [`Self::sync_stored`] when the scheduler for this library says
    /// it is due. Pass the scheduler for the active identity and its server.
    /// If automatic sync is turned off while waiting for the library turn,
    /// or a leave has uninstalled sync by then, returns [`IfDue::Off`]
    /// without starting the sync. A stop or retry
    /// delay that now prevents the attempt returns [`IfDue::NotDue`].
    /// Cancelling while queued counts as no attempt. Once the stored
    /// sync starts, cancellation counts as a failure.
    /// Where another operation holds the sync lock ([`SyncError::Busy`]) or the database cannot
    /// be opened, nothing is counted and the next automatic sync is due a few seconds on.
    /// An interrupted move updates the scheduler as soon as the identity
    /// switches, even if syncing the destination then fails. The job selects
    /// the scheduler's library before opening the database. If the schedule
    /// switches libraries during admission or identity loading (even if
    /// loading fails), the stored identity names a different library at
    /// sync time, or the local replica was reinstalled
    /// after the pending write check, the job
    /// returns [`SyncError::Identity`] with [`MembershipError::LibraryChanged`]
    /// without contacting the server or counting an attempt. Reload the
    /// active identity and use its scheduler and transport before retrying.
    ///
    /// When [`Synced::needs_another_round`] is true, the next automatic
    /// check is due without waiting for the idle interval. This lets a
    /// background job use [`Self::with_round_limit`] and yield between calls.
    /// The caller controls when to check again. Allow another sender time
    /// to finish if the last round reported `sending_elsewhere`.
    pub async fn sync_stored_if_due<T: Transport, S: CredentialStore, A: Apply>(
        &self,
        scheduler: &Scheduler,
        transport: &T,
        store: &S,
        now: impl Fn() -> u64 + Sync,
        apply: &mut A,
    ) -> Result<IfDue<Synced>, SyncError> {
        let job = scheduler.stored_turn(&self.turn, || {
            SyncError::Identity(Box::new(MembershipError::LibraryChanged))
        });
        let mut conn = match self.connect_for_round().await {
            Ok(conn) => conn,
            Err(error) => {
                // No run began to record it.
                scheduler.put_off();
                return Err(SyncError::Database(error));
            }
        };
        let result = scheduler
            .sync_if_due_with_turn(
                &mut conn,
                self.replica(),
                Some(job),
                || self.sync_lock(),
                async |_, run| {
                    if scheduler.unentitled() {
                        self.unentitled.store(true, Ordering::Relaxed);
                    }
                    let synced = self
                        .sync_stored_held(
                            transport,
                            store,
                            now,
                            apply,
                            Some((scheduler, run.library)),
                            |id| run.switched_to(id),
                        )
                        .await?;
                    run.follow_up = synced.needs_another_round();
                    Ok(synced)
                },
            )
            .await;
        // A job that ends before it reads the store forgets here what one that read it would.
        let left = match &result {
            Ok(IfDue::Off) => matches!(self.replica().installed(&mut conn).await, Ok(false)),
            Err(SyncError::Identity(e)) => matches!(**e, MembershipError::LibraryChanged),
            _ => false,
        };
        if left {
            self.forget_synced_as();
        }
        let _ = conn.close().await;
        result
    }

    /// Like [`Self::sync_stored`], calling `switched` once if this call successfully
    /// finishes an interrupted identity switch. It receives the new library ID
    /// before any attempt to sync the destination, including when that attempt
    /// fails or is cancelled. A normal sync of an already switched library does
    /// not call it.
    ///
    /// The callback runs under the library's turn and sync lock. Keep it brief.
    /// With [`crate::Scheduler::sync_if_due_with_run`] or [`crate::Scheduler::begin`],
    /// pass `|id| run.switched_to(id)` so the destination keeps its retry delay
    /// or stop. If the switch itself is interrupted, check the store on reopen.
    pub async fn sync_stored_with_switch<T: Transport, S: CredentialStore, A: Apply>(
        &self,
        transport: &T,
        store: &S,
        now: impl Fn() -> u64 + Sync,
        apply: &mut A,
        switched: impl FnOnce(LibraryId),
    ) -> Result<Synced, SyncError> {
        let _turn = self.turn.lock().await;
        let _lock = self.sync_lock()?;
        self.sync_stored_held(transport, store, now, apply, None, switched)
            .await
    }

    /// The caller holds the library turn and sync lock.
    async fn sync_stored_held<T: Transport, S: CredentialStore, A: Apply>(
        &self,
        transport: &T,
        store: &S,
        now: impl Fn() -> u64 + Sync,
        apply: &mut A,
        expected: Option<(&Scheduler, LibraryId)>,
        switched: impl FnOnce(LibraryId),
    ) -> Result<Synced, SyncError> {
        let identity = |e| SyncError::Identity(Box::new(e));
        let loaded = store.load().await;
        // Even a failed lookup belongs to the job that started it. After a
        // switch the caller needs to select the active library again.
        if expected.is_some_and(|(scheduler, library)| !scheduler.still_on(library)) {
            return Err(identity(MembershipError::LibraryChanged));
        }
        if !matches!(loaded, Ok(Some(_))) {
            // The store gives no secrets now, removed or locked away, so none are kept here.
            self.forget_synced_as();
        }
        let current = loaded
            .map_err(|e| identity(MembershipError::Store(e)))?
            .ok_or(identity(MembershipError::NoIdentity))?;
        let from = current.credentials.library_id();
        if expected.is_some_and(|(_, library)| library != from) {
            return Err(identity(MembershipError::LibraryChanged));
        }
        let credentials = self.remembered(current.credentials);
        let refused = match self.rounds_held(transport, &credentials, &now, apply).await {
            Err(SyncError::Client(refused)) => refused,
            synced => return synced,
        };
        let moved_to = match &refused {
            ClientError::MovedAway { to } => Some(*to),
            refused
                if refused_for_good(refused)
                    || refused.standing() == Some(Standing::DeviceRemoved) =>
            {
                None
            }
            _ => return Err(SyncError::Client(refused)),
        };
        let next = store
            .peek_next()
            .await
            .map_err(|e| identity(MembershipError::Store(e)))?
            .filter(|next| {
                next.library != from
                    && next.registration != Registration::Pending
                    && moved_to.is_none_or(|to| to == next.library)
            });
        let Some(next) = next else {
            return Err(SyncError::Client(refused));
        };
        let checked = match moved_to {
            // The database moved: what the move gave up was looked for before it did.
            Some(_) => None,
            None => {
                // The files held are not known here, so none is taken to be: where the old library
                // may still hold one a row names, the application's own call looks.
                let looked = fongo_sync_client::check_move(
                    &mut self.connect().await.map_err(SyncError::Database)?,
                    self.replica(),
                    transport,
                    &credentials,
                    &(),
                    &now,
                )
                .await;
                match looked {
                    Ok(checked) => Some(checked),
                    // The server says no more than it said to the sync.
                    Err(e)
                        if matches!(e, ClientError::WouldLose { .. }) || e.standing().is_some() =>
                    {
                        return Err(SyncError::Client(refused));
                    }
                    // Not looked for: the next sync asks again.
                    Err(e) => return Err(identity(MembershipError::NotChecked(e))),
                }
            }
        };
        let moved = self
            .finish_move_held(store, next.library, checked)
            .await
            .map_err(|error| match error {
                MembershipError::Busy => SyncError::Busy,
                error => identity(error),
            })?;
        // The library left is synced no more, wherever the one moved to is.
        self.forget_synced_as();
        switched(next.library);
        let mut synced = if moved.server == current.server {
            let credentials = self.remembered(moved.credentials);
            self.rounds_held(transport, &credentials, &now, apply)
                .await?
        } else {
            Synced::default()
        };
        synced.moved_to = Some(next.library);
        Ok(synced)
    }

    /// The device's identity in the library this one syncs with, which must be `seen`.
    pub(crate) async fn moving_from<S: CredentialStore>(
        &self,
        conn: &mut SqliteConnection,
        store: &S,
        seen: LibraryId,
    ) -> Result<Identity, MembershipError> {
        self.check_move(conn).await?;
        let current = store
            .load()
            .await
            .map_err(MembershipError::Store)?
            .ok_or(MembershipError::NoIdentity)?;
        if current.credentials.library_id() != seen {
            return Err(MembershipError::LibraryChanged);
        }
        Ok(current)
    }

    /// Read one snapshot before registration. Release it before calling
    /// the credential store or waiting for the server.
    pub(crate) async fn check_move(
        &self,
        conn: &mut SqliteConnection,
    ) -> Result<(), MembershipError> {
        let mut read = conn.begin().await.map_err(MembershipError::Database)?;
        let result = self.check_move_in(&mut read).await;
        read.rollback().await.map_err(MembershipError::Database)?;
        result
    }

    /// Check before registering a destination and again under the write lock.
    /// A move with no client state, or one already committed, skips resend,
    /// so the client may never have to read the registry itself. Check the
    /// registry first so a newer version is reported even with capture off.
    async fn check_move_in(&self, conn: &mut SqliteConnection) -> Result<(), MembershipError> {
        match self.replica().installed(conn).await {
            Ok(true) => {}
            Ok(false) => return Err(MembershipError::Off),
            Err(KernelError::NewerLayout { found, .. }) => {
                return Err(MembershipError::NewerKernel { found });
            }
            Err(error) => return Err(MembershipError::Kernel(error)),
        }
        if self
            .replica()
            .suspended(conn)
            .await
            .map_err(MembershipError::Kernel)?
        {
            return Err(MembershipError::Kernel(KernelError::Suspended));
        }
        fongo_sync_client::check_client_layout(conn)
            .await
            .map_err(MembershipError::Move)?;
        self.hooks()
            .check_schema(conn)
            .await
            .map_err(ClientError::Application)
            .map_err(MembershipError::Move)
    }

    /// The move from `current`'s library, under the turn and the sync lock.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn move_to<T: Transport, U: Transport, S: CredentialStore, F: FileStore>(
        &self,
        conn: &mut SqliteConnection,
        transport: &T,
        server: &str,
        store: &S,
        current: Identity,
        going: Going<'_>,
        losses: Losses<'_, U, F>,
        now: &(impl Fn() -> u64 + Sync),
    ) -> Result<Identity, MembershipError> {
        let _transfers = self.exclude_transfers()?;
        let from = current.credentials.library_id();
        let mut stored = store.load_next().await.map_err(MembershipError::Store)?;
        if stored
            .as_ref()
            .is_some_and(|stored| stored.credentials.library_id() == from)
        {
            drop_next(store).await?;
            stored = None;
        }
        let (ask, fresh) = match going {
            Going::Made { entitlement } => (Ask::Create { entitlement }, None),
            Going::Following(fresh) => (Ask::Join, Some(fresh)),
        };
        let purpose = match ask {
            Ask::Create { .. } => Purpose::Create,
            Ask::Join => Purpose::Join,
        };
        let reused = stored.clone().filter(|stored| {
            stored.purpose == purpose
                && stored.server == server
                && fresh
                    .as_ref()
                    .is_none_or(|fresh| stored.credentials.recovery_code() == fresh.recovery_code())
        });
        let reusing = reused.is_some();
        let mut identity = match (reused, fresh) {
            (Some(reused), _) => reused,
            (None, Some(fresh)) => Identity::new(*fresh, server, purpose),
            (None, None) => Identity::new(
                Credentials::for_new_library().map_err(MembershipError::Client)?,
                server,
                purpose,
            ),
        };
        let to = identity.credentials.library_id();
        if to == from {
            return Err(MembershipError::AlreadyOn);
        }
        if !reusing
            && stored.is_some_and(|stored| {
                stored.purpose == Purpose::Create
                    && (stored.create_sent || stored.registration != Registration::Pending)
            })
        {
            return Err(MembershipError::RemakeUnfinished);
        }
        // Before anything is stored or registered, so that a refusal leaves nothing behind.
        let grounds = self.grounds(conn, losses, &current, Some(to), now).await?;
        if !reusing {
            drop_next(store).await?;
        }
        let max = fongo_sync_client::max_envelope(transport)
            .await
            .map_err(MembershipError::Client)?;
        keep_next(store, &identity).await?;
        let marking = purpose == Purpose::Create && !identity.create_sent;
        if marking {
            identity.create_sent = true;
            keep_next(store, &identity).await?;
        }
        let answer = ask_server(transport, &identity.credentials, ask, now).await;
        // Only the mark this attempt set comes off: an earlier create with these credentials may
        // have reached the server.
        if marking && matches!(&answer, Err(ClientError::Transport(e)) if e.is_unsent()) {
            identity.create_sent = false;
            keep_next(store, &identity).await?;
        }
        identity.registration =
            registered(store, transport, &identity, ask, marking, answer, now).await?;
        keep_next(store, &identity).await?;
        let replica = Replica::clone(self.replica()).with_max_envelope(max);
        let (checked, discard) = match grounds {
            Grounds::Checked(checked, files) => (Some((checked, files)), false),
            Grounds::Committed => (None, false),
            Grounds::Discard => (None, true),
        };
        // A move that committed and stopped before its switch left `from` for a library whose
        // credentials were lost; one more from there finishes it, giving up what only that one holds.
        if let Some(left_for) = self.move_once(conn, &replica, checked, from, to).await?
            && (!discard
                || self
                    .move_once(conn, &replica, None::<(_, Looked<'_, ()>)>, left_for, to)
                    .await?
                    .is_some())
        {
            return Err(MembershipError::MoveUnfinished);
        }
        self.switch(conn, store, &current, identity).await
    }

    /// Why a move from `current`'s library, to `to` where that is known, may go ahead, or the
    /// refusal. Changes nothing.
    async fn grounds<'a, U: Transport, F: FileStore>(
        &self,
        conn: &mut SqliteConnection,
        losses: Losses<'a, U, F>,
        current: &Identity,
        to: Option<LibraryId>,
        now: &(impl Fn() -> u64 + Sync),
    ) -> Result<Grounds<'a, F>, MembershipError> {
        let Losses::Refuse { from, files } = losses else {
            return Ok(Grounds::Discard);
        };
        let (replica, credentials) = (self.replica(), &current.credentials);
        let files = Looked::new(files);
        match fongo_sync_client::check_move(conn, replica, from, credentials, &files, now).await {
            Ok(checked) => Ok(Grounds::Checked(checked, files)),
            Err(ClientError::MovedAway { to: there }) if Some(there) == to => {
                Ok(Grounds::Committed)
            }
            Err(error) => Err(losing(error)),
        }
    }

    /// Refuses a move to `to` as [`Library::move_to`] does, without making it.
    pub(crate) async fn may_move<U: Transport, F: FileStore>(
        &self,
        conn: &mut SqliteConnection,
        losses: Losses<'_, U, F>,
        current: &Identity,
        to: Option<LibraryId>,
        now: &(impl Fn() -> u64 + Sync),
    ) -> Result<(), MembershipError> {
        self.grounds(conn, losses, current, to, now).await.map(drop)
    }

    /// The kernel's move of the database from `from` to `to`, in a transaction of its own, on what
    /// was `checked` of `from`, or whatever it gives up; the library the database left `from` for,
    /// with nothing changed, where that is another. Refused where the store checked no longer holds
    /// a file a row names.
    async fn move_once<F: FileStore>(
        &self,
        conn: &mut SqliteConnection,
        replica: &Replica,
        checked: Option<(Checked, Looked<'_, F>)>,
        from: LibraryId,
        to: LibraryId,
    ) -> Result<Option<LibraryId>, MembershipError> {
        self.pacer().ready().await;
        let mut tx = conn
            .begin_with("BEGIN IMMEDIATE")
            .await
            .map_err(MembershipError::Database)?;
        let hold = self.pacer().begin();
        self.check_move_in(&mut tx).await?;
        let moved = match checked {
            Some((checked, files)) => {
                match fongo_sync_client::move_to_library(&mut tx, replica, checked, to).await {
                    // Last before the commit, as the application may drop one at any time and the
                    // move writes every change out first.
                    Ok(sent) => match files.gone(&mut tx, replica).await {
                        Ok(0) => Ok(sent),
                        Ok(files) => Err(ClientError::WouldLose {
                            changes: 0,
                            files,
                            unread: Some(0),
                        }),
                        Err(error) => return Err(MembershipError::NotChecked(error)),
                    },
                    refused => refused,
                }
            }
            None => {
                fongo_sync_client::move_to_library_and_discard(&mut tx, replica, from, to).await
            }
        };
        let moved = match moved {
            Ok(_) => tx
                .commit()
                .await
                .map(|()| None)
                .map_err(MembershipError::Database),
            Err(ClientError::MovedAway { to: left_for }) => Ok(Some(left_for)),
            Err(e @ ClientError::WouldLose { .. }) => Err(losing(e)),
            Err(e) => Err(MembershipError::Move(e)),
        };
        hold.end();
        moved
    }

    /// Makes `next`, which the store holds for a move that committed, the device's identity in
    /// place of `current`.
    async fn switch<S: CredentialStore>(
        &self,
        conn: &mut SqliteConnection,
        store: &S,
        current: &Identity,
        mut next: Identity,
    ) -> Result<Identity, MembershipError> {
        // The site's link covers only the library it was made for: the one moved to is linked
        // again there. `current` holds the link until the switch, so a move that stops before
        // this is finished with it too.
        if next.link.is_none()
            && let Some(link) = &current.link
        {
            next.link = Some(Link::at(&link.site));
            keep_next(store, &next).await?;
        }
        store
            .switch_to_next()
            .await
            .map_err(MembershipError::Store)?;
        match store.load().await.map_err(MembershipError::Store)? {
            Some(stored) if stored.same(&next) => {}
            _ => return Err(MembershipError::NotStored),
        }
        if store.secrets_in_file().await {
            self.tell_quietly(conn, &Told::SecretsInFile).await;
        }
        Ok(next)
    }
}

/// The library this database moved to from `from`, if it did.
async fn moved_to(
    conn: &mut SqliteConnection,
    from: LibraryId,
) -> Result<Option<LibraryId>, MembershipError> {
    // Asking for no files only checks, as every transfer does, that the database did not move.
    match fongo_sync_client::recoverable_downloads(conn, from, 0, None, 0).await {
        Ok(_) => Ok(None),
        Err(ClientError::MovedAway { to }) => Ok(Some(to)),
        Err(error) => Err(MembershipError::Client(error)),
    }
}

/// Whether the server `from` reaches still serves the library `current` syncs with, as a remake
/// asks before it makes another.
pub(crate) async fn still_served<U: Transport>(
    from: &U,
    current: &Identity,
    now: &(impl Fn() -> u64 + Sync),
) -> Result<(), MembershipError> {
    match fongo_sync_client::list_devices(from, &current.credentials, now).await {
        Ok(_) => Err(MembershipError::StillServed),
        Err(e)
            if matches!(
                e.standing(),
                Some(
                    Standing::LibraryDeleted
                        | Standing::NoSuchLibrary
                        | Standing::DeviceRemoved
                        | Standing::NotAMember
                )
            ) =>
        {
            Ok(())
        }
        Err(e) => Err(MembershipError::NotAsked(e)),
    }
}

/// What the server's answer to a move's registration says of the device. The credentials stored
/// go where the server will never take them, so that the next move makes new ones rather than ask
/// again: the device was removed, the library is deleted or not there, or its devices do not list
/// this one; or `first`, the first create sent with them, was refused for want of an
/// entitlement. A lapsed library keeps them, since it may be the one a create whose answer was
/// lost made, and renewing restores it.
async fn registered<T: Transport, S: CredentialStore>(
    store: &S,
    transport: &T,
    identity: &Identity,
    ask: Ask<'_>,
    first: bool,
    answer: Result<fongo_sync_client::Registered, ClientError>,
    now: &(impl Fn() -> u64 + Sync),
) -> Result<Registration, MembershipError> {
    let refused = match registration_of(answer) {
        Ok(registration) => return Ok(registration),
        Err(refused) => refused,
    };
    if refused.standing() == Some(Standing::NotEntitled) {
        // A repeat may meet the entitlement check before the server finds the library an earlier
        // create made.
        if first {
            drop_next(store).await?;
        }
        return Err(match ask {
            Ask::Create { entitlement: None } => MembershipError::EntitlementNeeded,
            _ => MembershipError::EntitlementRefused(refused),
        });
    }
    // A create answers `library_exists` both where the library's devices do not list this one
    // and where they could not be read: the list tells the two apart.
    let refused = match refused {
        ClientError::Server {
            code: fongo_sync_client::protocol::api::ErrorCode::LibraryExists,
            ..
        } => match fongo_sync_client::list_devices(transport, &identity.credentials, now).await {
            Err(ClientError::NotListed { .. }) => {
                drop_next(store).await?;
                return Err(MembershipError::Refused(refused));
            }
            Err(read @ ClientError::MalformedResponse(_)) => read,
            Err(read)
                if matches!(
                    read.standing(),
                    Some(
                        Standing::DeviceRemoved
                            | Standing::NotAMember
                            | Standing::NoSuchLibrary
                            | Standing::LibraryDeleted
                            | Standing::LibraryLapsed
                    )
                ) =>
            {
                read
            }
            _ => refused,
        },
        refused => refused,
    };
    if refused.standing() == Some(Standing::DeviceRemoved) {
        drop_next(store).await?;
        return Err(MembershipError::RemovedBeforeRegistering);
    }
    if refused_for_good(&refused) {
        drop_next(store).await?;
        return Err(MembershipError::Refused(refused));
    }
    Err(MembershipError::Client(refused))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_remakes_debug_output_hides_the_entitlement() {
        let asked = Remake {
            seen: LibraryId([0xab; 16]),
            entitlement: Some("token-secret"),
            force: true,
        };
        for text in [format!("{asked:?}"), format!("{asked:#?}")] {
            assert!(!text.contains("token-secret"), "{text}");
            for shown in ["LibraryId(abab", "entitlement: Some(", "force: true"] {
                assert!(text.contains(shown), "no {shown} in {text}");
            }
        }
    }
}
