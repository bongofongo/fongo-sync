//! Staff availability: each employee answers in a library of their own, which only their
//! device and the manager's hold; the manager's decisions go in an approvals library that no
//! employee holds. The manager's device keeps one database per library.

#[allow(dead_code)]
mod common;

use common::*;
use fongo_sync_client::protocol::LibraryKeys;
use fongo_sync_client::protocol::api::ErrorCode;
use fongo_sync_client::sqlite::{Collection, Registry};
use fongo_sync_client::{Credentials, Error, Refusal};
use fongo_sync_testkit::seeded::assert_settled;
use fongo_sync_testkit::{Device, TestServer, settle};
use sqlx::query_as;

const SCHEMA: [&str; 2] = [
    "CREATE TABLE answers (employee TEXT NOT NULL, day TEXT NOT NULL, answer TEXT NOT NULL,
        PRIMARY KEY (employee, day))",
    "CREATE TABLE decisions (employee TEXT NOT NULL, day TEXT NOT NULL, decision TEXT NOT NULL,
        PRIMARY KEY (employee, day))",
];

fn registry() -> Registry {
    Registry::new(vec![
        Collection::natural("answers", "answers", &["employee", "day"])
            .field("employee")
            .field("day")
            .field("answer"),
        Collection::natural("decisions", "decisions", &["employee", "day"])
            .field("employee")
            .field("day")
            .field("decision"),
    ])
    .unwrap()
}

const EMPLOYEES: [&str; 2] = ["ann", "ben"];

struct Rota {
    server: TestServer,
    /// Each employee's library: the employee's device, then the manager's database for it.
    staff: Vec<Vec<Device>>,
    /// The approvals library: the manager's device, then a second manager device.
    approvals: Vec<Device>,
}

async fn rota() -> Rota {
    let server = TestServer::new();
    server.page_batches(1);
    let mut staff = Vec::new();
    for _ in EMPLOYEES {
        staff.push(library_of(&server, 2, &SCHEMA, &registry()).await);
    }
    let approvals = library_of(&server, 2, &SCHEMA, &registry()).await;
    Rota {
        server,
        staff,
        approvals,
    }
}

async fn answer(device: &mut Device, employee: &str, day: &str, answer: &str) {
    run(
        device,
        &[format!(
            "INSERT INTO answers VALUES ('{employee}', '{day}', '{answer}')
               ON CONFLICT DO UPDATE SET answer = excluded.answer"
        )],
    )
    .await;
}

/// What the manager's device does with what it received: an answer counts as the answer of the
/// employee whose library it came from, whatever the row says; one labelled otherwise is set
/// aside. Each answer of yes is approved, once. The answers set aside, as `library: row`.
async fn ingest(rota: &mut Rota) -> Vec<String> {
    let mut aside = Vec::new();
    for (owner, library) in EMPLOYEES.iter().zip(rota.staff.iter_mut()) {
        let manager = &mut library[1];
        manager.sync(&rota.server).await.unwrap();
        let rows: Vec<(String, String, String)> =
            query_as("SELECT employee, day, answer FROM answers ORDER BY employee, day")
                .fetch_all(&mut manager.conn)
                .await
                .unwrap();
        for (employee, day, answer) in rows {
            if employee != *owner {
                aside.push(format!("{owner}: {employee} {day} {answer}"));
            } else if answer == "yes" {
                rota.approvals[0]
                    .execute(&format!(
                        "INSERT INTO decisions VALUES ('{owner}', '{day}', 'approved')
                           ON CONFLICT DO NOTHING"
                    ))
                    .await
                    .unwrap();
            }
        }
    }
    aside
}

async fn finish(rota: &mut Rota) {
    for devices in rota.staff.iter_mut().chain([&mut rota.approvals]) {
        settle(devices, &rota.server).await.unwrap();
        let keys = devices[0].credentials.library().clone();
        assert_settled(devices, &rota.server, &keys).await;
    }
}

async fn answers(device: &mut Device) -> Vec<String> {
    strings(
        device,
        "SELECT employee || ' ' || day || ' ' || answer FROM answers ORDER BY 1",
    )
    .await
}

async fn decisions(device: &mut Device) -> Vec<String> {
    strings(
        device,
        "SELECT employee || ' ' || day || ' ' || decision FROM decisions ORDER BY 1",
    )
    .await
}

/// Ann and Ben answer apart; the three of them come online in `order` (0 Ann, 1 Ben, 2 the
/// manager, who ingests and approves). The first to come online loses the reply to its append:
/// an employee's answers, or the manager's approvals.
#[tokio::test]
async fn answers_given_apart_reach_the_manager_and_no_employee_receives_anothers() {
    for order in ORDERS {
        let mut r = rota().await;
        answer(&mut r.staff[0][0], "ann", "mon", "yes").await;
        answer(&mut r.staff[0][0], "ann", "tue", "no").await;
        answer(&mut r.staff[1][0], "ben", "mon", "yes").await;
        answer(&mut r.staff[1][0], "ben", "wed", "yes").await;
        for (step, who) in order.into_iter().enumerate() {
            if who == 2 {
                assert_eq!(ingest(&mut r).await, Vec::<String>::new());
                if step == 0 {
                    r.approvals[0]
                        .execute("INSERT INTO decisions VALUES ('ben', 'fri', 'closed')")
                        .await
                        .unwrap();
                    lose_reply(&mut r.approvals[0], &r.server).await;
                } else {
                    r.approvals[0].sync(&r.server).await.unwrap();
                }
            } else if step == 0 {
                lose_reply(&mut r.staff[who][0], &r.server).await;
            } else {
                r.staff[who][0].sync(&r.server).await.unwrap();
            }
        }
        r.staff[0][0].sync(&r.server).await.unwrap();
        r.staff[1][0].sync(&r.server).await.unwrap();
        assert_eq!(ingest(&mut r).await, Vec::<String>::new());
        finish(&mut r).await;

        let at = format!("order {order:?}");
        let ann = ["ann mon yes", "ann tue no"];
        let ben = ["ben mon yes", "ben wed yes"];
        for i in 0..2 {
            assert_eq!(
                answers(&mut r.staff[0][i]).await,
                ann,
                "{at}, ann's library {i}"
            );
            assert_eq!(
                answers(&mut r.staff[1][i]).await,
                ben,
                "{at}, ben's library {i}"
            );
            assert_eq!(
                decisions(&mut r.staff[0][i]).await,
                Vec::<String>::new(),
                "{at}"
            );
            assert_eq!(
                decisions(&mut r.staff[1][i]).await,
                Vec::<String>::new(),
                "{at}"
            );
        }
        let mut approved = vec!["ann mon approved", "ben mon approved", "ben wed approved"];
        if order[0] == 2 {
            approved.insert(1, "ben fri closed");
        }
        for (i, device) in r.approvals.iter_mut().enumerate() {
            assert_eq!(decisions(device).await, approved, "{at}, approvals {i}");
        }

        let ann_keys = r.staff[0][0].credentials.library().clone();
        let in_anns = format!("{:?}", r.server.changes(&ann_keys));
        assert!(in_anns.contains("ann") && !in_anns.contains("ben"), "{at}");
        let ben_keys = r.staff[1][0].credentials.library().clone();
        let in_bens = format!("{:?}", r.server.changes(&ben_keys));
        assert!(in_bens.contains("ben") && !in_bens.contains("ann"), "{at}");
        assert!(
            r.server
                .changes(&LibraryKeys::new(ann_keys.id, *ben_keys.secret()))
                .is_empty()
        );
    }
}

/// Ben's device writes an answer labelled as Ann's in Ben's own library. Nothing in the kernel
/// stops it: the manager's database for Ben's library holds the row as written. The manager's
/// ingest, which trusts the library and not the label, sets it aside.
#[tokio::test]
async fn an_answer_labelled_as_another_employees_is_delivered_and_the_manager_sets_it_aside() {
    let mut r = rota().await;
    answer(&mut r.staff[0][0], "ann", "wed", "no").await;
    answer(&mut r.staff[1][0], "ben", "wed", "yes").await;
    answer(&mut r.staff[1][0], "ann", "wed", "yes").await;
    for library in r.staff.iter_mut() {
        library[0].sync(&r.server).await.unwrap();
    }
    assert_eq!(ingest(&mut r).await, ["ben: ann wed yes"]);
    finish(&mut r).await;

    assert_eq!(
        answers(&mut r.staff[1][1]).await,
        ["ann wed yes", "ben wed yes"]
    );
    assert_eq!(answers(&mut r.staff[0][1]).await, ["ann wed no"]);
    assert_eq!(answers(&mut r.staff[0][0]).await, ["ann wed no"]);
    for device in r.approvals.iter_mut() {
        assert_eq!(decisions(device).await, ["ben wed approved"]);
    }
}

/// The manager's database for Ann's library opened with Ben's library secret: it is still a
/// listed device of Ann's library, so the server serves it, and every envelope it reads fails
/// to open and is refused, never applied. A device of Ben's library that names Ann's library is
/// refused by the server, with an error the application can show.
#[tokio::test]
async fn a_wrong_key_for_a_library_is_refused_and_reported() {
    let mut r = rota().await;
    answer(&mut r.staff[0][0], "ann", "thu", "yes").await;
    r.staff[0][0].sync(&r.server).await.unwrap();
    let ann = r.staff[0][1].credentials.clone();
    let ben = r.staff[1][1].credentials.clone();

    let mixed = Credentials::new(
        LibraryKeys::new(ann.library_id(), *ben.library().secret()),
        ann.device().clone(),
        ann.epoch(),
    );
    let mut wrong_secret = device_of(&SCHEMA, &registry(), mixed).await;
    let report = wrong_secret.sync(&r.server).await.unwrap();
    let reasons: Vec<Refusal> = report.refused.iter().map(|r| r.reason).collect();
    assert_eq!(reasons, [Refusal::Undecryptable], "{report:#?}");
    assert_eq!(answers(&mut wrong_secret).await, Vec::<String>::new());

    let outsider = Credentials::new(ann.library().clone(), ben.device().clone(), ben.epoch());
    let mut not_listed = device_of(&SCHEMA, &registry(), outsider).await;
    let error = not_listed.sync(&r.server).await.unwrap_err();
    assert!(
        matches!(
            error,
            Error::Server {
                status: 401,
                code: ErrorCode::UnknownDevice
            }
        ),
        "{error:?}"
    );
    assert_eq!(
        error.to_string(),
        "server refused the request (401): the signing device is not registered in this library"
    );
    assert_eq!(answers(&mut not_listed).await, Vec::<String>::new());

    assert_eq!(answers(&mut r.staff[0][1]).await, Vec::<String>::new());
    r.staff[0][1].sync(&r.server).await.unwrap();
    assert_eq!(answers(&mut r.staff[0][1]).await, ["ann thu yes"]);
}
