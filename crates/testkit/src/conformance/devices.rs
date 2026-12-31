//! The checks of `docs/self-hosting.md`, "Devices and removal", and two devices with databases of
//! their own that sync through the server.

use fongo_sync_client::protocol::api::{
    AddDevice, DeviceRecord, Devices, ErrorCode, ReadBatches, RemoveDevice, Route, SignedWrapKey,
    batches_path, devices_path,
};
use fongo_sync_client::protocol::{DeviceId, MemberCheck};
use fongo_sync_client::sqlite::{Collection, Registry, Replica};
use fongo_sync_client::{Credentials, Error, Removal, Transport, sync};

use super::Report;
use super::log::{hash, offers_read_have};
use super::probe::{
    Checked, Library, Suite, adding, another_device, ensure, envelope, failed, forged, get,
    new_credentials, post, post_json, random_16, skipped,
};
use crate::Device;

const DEVICES: &str = "Devices and removal";
const LOG: &str = "The log";

/// The most devices added to find out whether a server keeps to the limit it states.
const MOST: u32 = 32;

pub(super) async fn run<T: Transport>(suite: &Suite<'_, T>, report: &mut Report) {
    let mut made = None;
    report
        .run(
            DEVICES,
            "every key is listed in the order added, with the wrap key and proof it registered",
            async {
                let lib = suite.library().await?;
                let third = another_device(&lib.first);
                listed(suite, &lib, &third).await?;
                made = Some((lib, third));
                Ok(())
            },
        )
        .await;
    if let Some((lib, third)) = &made {
        report
            .run(
                DEVICES,
                "adding a device that is listed succeeds and changes nothing",
                added_twice(suite, lib),
            )
            .await;
        report
            .run(
                DEVICES,
                "a device whose wrap key it did not sign is invalid_proof and is not listed",
                unproven(suite, lib),
            )
            .await;
        report
            .run(
                DEVICES,
                "last_seen is the start of the hour of the key's last request",
                last_seen(suite, lib),
            )
            .await;
        removal(suite, report, lib, third).await;
    }
    report
        .run(
            DEVICES,
            "a device past max_devices is device_limit, the recovery key and removed ones not \
             counted",
            limit(suite),
        )
        .await;
    report
        .run(
            LOG,
            "devices that edit apart converge, and one that joins later reads it all",
            converge(suite),
        )
        .await;
    report
        .run(
            DEVICES,
            "a client that is removed stops syncing until it joins again",
            removed_client(suite),
        )
        .await;
}

/// The checks of removing `third`, in an order that leaves it listed and served.
async fn removal<T: Transport>(
    suite: &Suite<'_, T>,
    report: &mut Report,
    lib: &Library,
    third: &Credentials,
) {
    report
        .run(
            DEVICES,
            "removing the recovery key is forbidden, and removing a stranger changes nothing",
            removes_nothing(suite, lib),
        )
        .await;
    report
        .run(
            DEVICES,
            "a device that is removed stays listed, marked removed, and its envelopes stay",
            removed_stays_listed(suite, lib, third),
        )
        .await;
    report
        .run(
            DEVICES,
            "a removed device is device_removed on every route",
            removed_is_refused(suite, lib, third),
        )
        .await;
    report
        .run(
            DEVICES,
            "a removed device is device_removed on a read with have, before the envelope is \
             compared",
            removed_has_nothing(suite, lib, third),
        )
        .await;
    report
        .run(
            DEVICES,
            "only a request the removed key signed learns that it was removed",
            removed_and_forged(suite, lib, third),
        )
        .await;
    report
        .run(
            DEVICES,
            "a removed device that is added again is served, with the wrap key and proof it sends",
            restored(suite, lib, third),
        )
        .await;
    report
        .run(
            DEVICES,
            "a device may remove itself",
            removes_itself(suite, lib),
        )
        .await;
}

/// The list without when each key was last seen, which moves by itself.
fn still(devices: Devices) -> Vec<DeviceRecord> {
    let mut devices = devices.devices;
    for device in &mut devices {
        device.last_seen = None;
    }
    devices
}

fn find<'d>(devices: &'d Devices, of: &Credentials) -> Checked<&'d DeviceRecord> {
    let key = of.device().verifying_key();
    match devices.devices.iter().find(|d| d.public_key == key) {
        Some(record) => Ok(record),
        None => failed("a device that was added is not in the device list"),
    }
}

/// Fails unless `devices` lists `of` as `added` registered it, neither removed nor the recovery
/// key.
fn registered(devices: &Devices, of: &Credentials, added: &AddDevice) -> Checked {
    let record = find(devices, of)?;
    ensure(!record.recovery && !record.removed, || {
        format!("a device is listed as the recovery key or as removed: {record:?}")
    })?;
    ensure(record.wrap == added.wrap, || {
        "a device is listed with another wrap key or wrap proof than it registered".to_owned()
    })?;
    ensure(of.check_member(record) == MemberCheck::Valid, || {
        "a device is listed without the member_proof it registered".to_owned()
    })
}

async fn listed<T: Transport>(suite: &Suite<'_, T>, lib: &Library, third: &Credentials) -> Checked {
    let answered = suite
        .add(lib.first.device(), lib.id, &adding(third))
        .await?;
    let devices = suite.devices(&lib.second).await?;
    ensure(still(answered) == still(devices.clone()), || {
        "adding a device was answered with another list than the device list read next".to_owned()
    })?;
    let members = [&lib.first, &lib.second, third];
    for member in members {
        registered(&devices, member, &adding(member))?;
    }
    let keys: Vec<_> = devices
        .devices
        .iter()
        .filter(|d| !d.recovery)
        .map(|d| d.public_key)
        .collect();
    let due = members.map(|m| m.device().verifying_key());
    ensure(keys == due, || {
        format!(
            "three devices were added in turn; the list holds {} keys not marked as the recovery \
             key, or in another order",
            keys.len()
        )
    })?;
    let recovery = lib.first.library().recovery_signing_key().verifying_key();
    let marked: Vec<_> = devices.devices.iter().filter(|d| d.recovery).collect();
    ensure(
        matches!(marked[..], [d] if d.public_key == recovery && !d.removed),
        || "the device list does not mark the recovery key as such, and no other key".to_owned(),
    )
}

async fn added_twice<T: Transport>(suite: &Suite<'_, T>, lib: &Library) -> Checked {
    let before = still(suite.devices(&lib.first).await?);
    let renewed = adding(&another_wrap_key(&lib.second));
    for add in [adding(&lib.second), renewed] {
        suite.add(lib.first.device(), lib.id, &add).await?;
        let after = still(suite.devices(&lib.first).await?);
        ensure(before == after, || {
            "adding a device that is listed changed the device list".to_owned()
        })?;
    }
    Ok(())
}

/// The same device with a new wrap key.
fn another_wrap_key(of: &Credentials) -> Credentials {
    let wrap = another_device(of);
    let wrap = wrap.wrap_secret().expect("new credentials have one");
    of.clone().with_wrap_secret(wrap.clone())
}

async fn unproven<T: Transport>(suite: &Suite<'_, T>, lib: &Library) -> Checked {
    let new = another_device(&lib.first);
    let mut add = adding(&new);
    let wrap_key = new.wrap_key().expect("new credentials have one");
    add.wrap = Some(SignedWrapKey::new(lib.id, lib.second.device(), wrap_key));
    suite
        .ask(
            "a device to add whose wrap key another device signed",
            lib.first.device(),
            post_json(devices_path(lib.id), &add),
        )
        .await?
        .refused(&[ErrorCode::InvalidProof])?;
    let devices = suite.devices(&lib.first).await?;
    ensure(find(&devices, &new).is_err(), || {
        "a device whose add was refused is listed".to_owned()
    })
}

async fn last_seen<T: Transport>(suite: &Suite<'_, T>, lib: &Library) -> Checked {
    let hour = |at: u64| at - at % 3600;
    // The server's clock is within the skew of this one, or it would have refused the request.
    let from = hour(suite.now().saturating_sub(suite.caps.skew_secs));
    suite.devices(&lib.first).await?;
    let devices = suite.devices(&lib.first).await?;
    let to = hour(suite.now().saturating_add(suite.caps.skew_secs));
    let Some(seen) = find(&devices, &lib.first)?.last_seen else {
        return failed("a device that has just made a request is listed without last_seen");
    };
    ensure(seen % 3600 == 0 && (from..=to).contains(&seen), || {
        format!(
            "a device that made a request in the hour from {from} or the one from {to} is listed \
             with last_seen {seen}"
        )
    })
}

fn offers_removal<T>(suite: &Suite<'_, T>) -> Checked {
    if suite.caps.device_removal {
        Ok(())
    } else {
        skipped("the capabilities do not offer device_removal")
    }
}

async fn remove<T: Transport>(
    suite: &Suite<'_, T>,
    by: &Credentials,
    device: DeviceId,
) -> Checked<Devices> {
    let path = Route::RemoveDevice(by.library_id()).path();
    suite
        .ask(
            "a device to remove",
            by.device(),
            post_json(path, &RemoveDevice { device }),
        )
        .await?
        .json()
}

async fn removes_nothing<T: Transport>(suite: &Suite<'_, T>, lib: &Library) -> Checked {
    offers_removal(suite)?;
    let before = still(suite.devices(&lib.first).await?);
    let recovery = lib.first.library().recovery_signing_key().verifying_key();
    let named = RemoveDevice {
        device: DeviceId::of(&recovery),
    };
    suite
        .ask(
            "the recovery key to remove",
            lib.first.device(),
            post_json(Route::RemoveDevice(lib.id).path(), &named),
        )
        .await?
        .refused(&[ErrorCode::Forbidden])?;
    let answered = still(remove(suite, &lib.first, DeviceId(random_16())).await?);
    let after = still(suite.devices(&lib.first).await?);
    ensure(before == after && before == answered, || {
        "removing the recovery key, refused, or an id not listed changed the device list".to_owned()
    })
}

async fn removed_stays_listed<T: Transport>(
    suite: &Suite<'_, T>,
    lib: &Library,
    third: &Credentials,
) -> Checked {
    offers_removal(suite)?;
    suite.append(third, &envelope(third)).await?;
    let log = suite.log(&lib.first).await?;
    let mut due = still(suite.devices(&lib.first).await?);
    let key = third.device().verifying_key();
    for device in due.iter_mut().filter(|d| d.public_key == key) {
        device.removed = true;
    }
    // Twice, since a device repeats a removal whose answer it lost.
    for _ in 0..2 {
        let answered = still(remove(suite, &lib.first, third.device_id()).await?);
        let after = still(suite.devices(&lib.first).await?);
        ensure(due == answered && due == after, || {
            "removing a device did not mark its record removed and leave the rest as it was"
                .to_owned()
        })?;
    }
    ensure(suite.log(&lib.first).await? == log, || {
        "removing a device changed the log".to_owned()
    })
}

/// Fails, for a check that needs `third` removed, where the check that removes it did not.
async fn is_removed<T: Transport>(
    suite: &Suite<'_, T>,
    lib: &Library,
    third: &Credentials,
) -> Checked {
    offers_removal(suite)?;
    let devices = suite.devices(&lib.first).await?;
    ensure(find(&devices, third)?.removed, || {
        "a device that was removed is not listed as removed".to_owned()
    })
}

async fn removed_is_refused<T: Transport>(
    suite: &Suite<'_, T>,
    lib: &Library,
    third: &Credentials,
) -> Checked {
    is_removed(suite, lib, third).await?;
    let log = suite.log(&lib.first).await?;
    let own = DeviceId::of(&third.device().verifying_key());
    let held = log
        .iter()
        .map(|b| &b.envelope)
        .find(|e| e.get(17..33) == Some(&own.0[..]));
    let Some(held) = held else {
        return failed("the log lost the envelope of a device that was removed");
    };
    let mut requests = suite.device_routes(third);
    requests.extend([
        get(devices_path(lib.id)),
        post_json(devices_path(lib.id), &adding(third)),
        post(batches_path(lib.id), held.clone()),
    ]);
    for request in requests {
        suite
            .ask("a removed device's request", third.device(), request)
            .await?
            .refused(&[ErrorCode::DeviceRemoved])?;
    }
    ensure(suite.log(&lib.first).await? == log, || {
        "a removed device's append changed the log".to_owned()
    })
}

async fn removed_has_nothing<T: Transport>(
    suite: &Suite<'_, T>,
    lib: &Library,
    third: &Credentials,
) -> Checked {
    offers_read_have(suite)?;
    is_removed(suite, lib, third).await?;
    let log = suite.log(&lib.first).await?;
    let Some(last) = log.last() else {
        return failed("the log lost the envelope of a device that was removed");
    };
    let read = ReadBatches {
        after: last.seq,
        limit: Some(1),
        have: Some(hash(&last.envelope)),
    };
    suite
        .ask(
            "a removed device's read with have",
            third.device(),
            get(read.target(lib.id)),
        )
        .await?
        .refused(&[ErrorCode::DeviceRemoved])
}

async fn removed_and_forged<T: Transport>(
    suite: &Suite<'_, T>,
    lib: &Library,
    third: &Credentials,
) -> Checked {
    is_removed(suite, lib, third).await?;
    let request = suite.sign(third.device(), get(devices_path(lib.id)));
    suite
        .send(
            "a removed device's request, its signature altered",
            forged(request),
        )
        .await?
        .refused(&[ErrorCode::BadSignature])
}

async fn restored<T: Transport>(
    suite: &Suite<'_, T>,
    lib: &Library,
    third: &Credentials,
) -> Checked {
    is_removed(suite, lib, third).await?;
    let renewed = another_wrap_key(third);
    let recovery = lib.first.library().recovery_signing_key();
    suite.add(&recovery, lib.id, &adding(&renewed)).await?;
    let devices = suite.devices(&renewed).await?;
    registered(&devices, &renewed, &adding(&renewed))?;
    suite.append(&renewed, &envelope(&renewed)).await?;
    Ok(())
}

async fn removes_itself<T: Transport>(suite: &Suite<'_, T>, lib: &Library) -> Checked {
    offers_removal(suite)?;
    let devices = remove(suite, &lib.second, lib.second.device_id()).await?;
    ensure(find(&devices, &lib.second)?.removed, || {
        "a device that removed itself is not listed as removed".to_owned()
    })?;
    suite
        .ask(
            "a request of a device that removed itself",
            lib.second.device(),
            get(devices_path(lib.id)),
        )
        .await?
        .refused(&[ErrorCode::DeviceRemoved])
}

async fn limit<T: Transport>(suite: &Suite<'_, T>) -> Checked {
    let Some(max) = suite.caps.max_devices else {
        return skipped("the capabilities state no max_devices");
    };
    if max > MOST {
        return skipped(format!("max_devices is {max}, more than this suite adds"));
    }
    let first = new_credentials();
    suite.create(&first).await?;
    let mut last = first.clone();
    for _ in 1..max {
        last = another_device(&first);
        suite
            .add(first.device(), first.library_id(), &adding(&last))
            .await?;
    }
    let one_more = another_device(&first);
    let refused = async |what: &str, device: &Credentials| {
        let request = post_json(devices_path(first.library_id()), &adding(device));
        suite
            .ask(what, first.device(), request)
            .await?
            .refused(&[ErrorCode::DeviceLimit])
    };
    refused("one device more than max_devices", &one_more).await?;
    // One that is listed needs no slot.
    suite
        .add(first.device(), first.library_id(), &adding(&last))
        .await?;
    if suite.caps.device_removal && max > 1 {
        remove(suite, &first, last.device_id()).await?;
        suite
            .add(first.device(), first.library_id(), &adding(&one_more))
            .await?;
        refused("a removed device to restore where no slot is free", &last).await?;
    }
    Ok(())
}

const SCHEMA: [&str; 2] = [
    "CREATE TABLE books (id INTEGER PRIMARY KEY, title TEXT, year INTEGER)",
    "CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT, \
     book_id INTEGER REFERENCES books(id) ON DELETE CASCADE)",
];

/// A device with a database of its own.
async fn device(credentials: Credentials) -> Result<Device, Error> {
    let registry = Registry::new(vec![
        Collection::minted("books", "books", "id")
            .field("title")
            .field("year"),
        Collection::minted("notes", "notes", "id")
            .owner("book_id", "books")
            .field("body"),
    ])?;
    Device::in_memory(&SCHEMA, Replica::new(registry), credentials).await
}

/// What a call of the client that should have succeeded says.
fn client<V>(result: Result<V, Error>) -> Checked<V> {
    result.or_else(|error| failed(format!("the client could not go on: {error} ({error:?})")))
}

/// Syncs every device in turn until a round in which none sent anything or had more to read.
async fn settle<T: Transport>(suite: &Suite<'_, T>, devices: &mut [Device]) -> Checked {
    for _ in 0..100 {
        let mut quiet = true;
        for d in devices.iter_mut() {
            let now = suite.options.now;
            let synced = sync(
                &mut d.conn,
                &d.replica,
                suite.transport,
                &d.credentials,
                now,
            );
            let report = client(synced.await)?;
            quiet &= report.sent == 0 && !report.more;
        }
        if quiet {
            return Ok(());
        }
    }
    failed("the devices still had something to send or read after 100 rounds of syncing")
}

async fn write(device: &mut Device, statements: &[&str]) -> Checked {
    for statement in statements {
        client(device.execute(statement).await)?;
    }
    Ok(())
}

async fn converge<T: Transport>(suite: &Suite<'_, T>) -> Checked {
    let lib = suite.library().await?;
    let mut devices = vec![
        client(device(lib.first.clone()).await)?,
        client(device(lib.second.clone()).await)?,
    ];
    write(
        &mut devices[0],
        &["INSERT INTO books (title) VALUES ('Middlemarch'), ('Emma'), ('Persuasion')"],
    )
    .await?;
    settle(suite, &mut devices).await?;
    write(
        &mut devices[0],
        &[
            "UPDATE books SET year = 1871 WHERE title = 'Middlemarch'",
            "DELETE FROM books WHERE title = 'Emma'",
        ],
    )
    .await?;
    write(
        &mut devices[1],
        &[
            "INSERT INTO notes (body, book_id) \
             SELECT 'Dorothea', id FROM books WHERE title = 'Middlemarch'",
            "UPDATE books SET title = 'Middlemarch, 1871' WHERE title = 'Middlemarch'",
        ],
    )
    .await?;
    settle(suite, &mut devices).await?;

    let late = another_device(&lib.first);
    if suite.caps.max_devices.is_none_or(|max| max > 2) {
        let recovery = lib.first.library().recovery_signing_key();
        suite.add(&recovery, lib.id, &adding(&late)).await?;
        devices.push(client(device(late).await)?);
        settle(suite, &mut devices).await?;
    }

    let mut held = Vec::new();
    for d in &mut devices {
        held.push((client(d.rows().await)?, client(d.merged().await)?));
    }
    let (rows, _) = &held[0];
    let has = |end: &str| rows.iter().any(|row| row.ends_with(end));
    ensure(
        rows.len() == 3
            && has("title='Middlemarch, 1871' year=1871")
            && has("title='Persuasion' year=NULL")
            && has("body='Dorothea'"),
        || format!("the first device holds other rows than were written: {rows:#?}"),
    )?;
    ensure(held.iter().all(|h| *h == held[0]), || {
        let rows: Vec<_> = held.iter().map(|(rows, _)| rows).collect();
        format!("the devices settled and hold different rows or states: {rows:#?}")
    })
}

async fn removed_client<T: Transport>(suite: &Suite<'_, T>) -> Checked {
    offers_removal(suite)?;
    let now = suite.options.now;
    let lib = suite.library().await?;
    let mut devices = vec![client(device(lib.first.clone()).await)?];
    let mut second = client(device(lib.second.clone()).await)?;
    write(&mut second, &["INSERT INTO books (title) VALUES ('Emma')"]).await?;

    let list = fongo_sync_client::list_devices(suite.transport, &lib.first, now).await;
    let live = client(list)?.live().count();
    ensure(live == 2, || {
        format!("a library of two devices lists {live}")
    })?;
    let removed =
        fongo_sync_client::remove_device(suite.transport, &lib.first, lib.second.device_id(), now);
    match client(removed.await)? {
        Removal::Removed(_) => {}
        other => return failed(format!("removing a listed device did {other:?}")),
    }
    let synced = sync(
        &mut second.conn,
        &second.replica,
        suite.transport,
        &second.credentials,
        now,
    );
    match synced.await {
        Err(Error::Server {
            code: ErrorCode::DeviceRemoved,
            ..
        }) => {}
        other => {
            let came = other.map(|report| format!("{} changes sent", report.sent));
            return failed(format!(
                "a sync of a device that was removed was not refused device_removed: {came:?}"
            ));
        }
    }
    let rejoined = fongo_sync_client::join_library_with(suite.transport, &lib.second, now);
    client(rejoined.await)?;
    devices.push(second);
    settle(suite, &mut devices).await?;
    let rows = client(devices[0].rows().await)?;
    ensure(rows.len() == 1, || {
        format!(
            "what a device wrote while it was removed did not arrive once it rejoined: {rows:?}"
        )
    })
}
