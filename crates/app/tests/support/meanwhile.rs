//! A server beside which another acts at a chosen step of what a device asks it.

use std::future::Future;
use std::sync::Mutex;

use fongo_sync_client::{Request, Response, Transport, TransportError};
use fongo_sync_testkit::{Endpoint, TestServer};

/// The server, where `act` runs to its end once the server has handled the request numbered
/// `after`, from 1, and before the device gets the answer.
pub struct Meanwhile<'a, F> {
    server: &'a TestServer,
    after: usize,
    act: Mutex<Option<F>>,
    asked: Mutex<Vec<Endpoint>>,
}

impl<'a, F> Meanwhile<'a, F> {
    pub fn new(server: &'a TestServer, after: usize, act: F) -> Meanwhile<'a, F> {
        Meanwhile {
            server,
            after,
            act: Mutex::new(Some(act)),
            asked: Mutex::new(Vec::new()),
        }
    }

    /// The request after which the other acted, if the device made that many.
    pub fn acted(&self) -> Option<Endpoint> {
        self.asked.lock().unwrap().get(self.after - 1).copied()
    }
}

impl<F: Future<Output = ()> + Send> Transport for Meanwhile<'_, F> {
    async fn send(&self, request: Request) -> Result<Response, TransportError> {
        let now = {
            let mut asked = self.asked.lock().unwrap();
            asked.push(Endpoint::of(&request));
            asked.len() == self.after
        };
        let answer = self.server.send(request).await;
        let act = now.then(|| self.act.lock().unwrap().take()).flatten();
        if let Some(act) = act {
            act.await;
        }
        answer
    }
}
