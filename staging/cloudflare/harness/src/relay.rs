//! A relay on this computer that everything between the harness and the server passes through. It
//! counts the bytes as they are on the wire, and breaks a connection after as many as it is told
//! to, so that the server is left with part of a request, or a device with part of an answer.

use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

use crate::Failure;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Way {
    /// To the server.
    Up,
    Down,
}

#[derive(Debug, Default)]
struct State {
    up: u64,
    down: u64,
    /// The way of the bytes after which a connection breaks, and how many of them are left.
    cut: Option<(Way, u64)>,
}

/// Lives as long as the runtime it was started on.
pub struct Relay {
    /// The server's address by way of this relay.
    pub url: String,
    state: Arc<Mutex<State>>,
}

fn locked(state: &Mutex<State>) -> MutexGuard<'_, State> {
    state.lock().unwrap_or_else(PoisonError::into_inner)
}

impl Relay {
    /// Starts a relay to the server at `url`. For `https://` it is a proxy that every client made
    /// after this uses, so that TLS stays between client and server; for `http://`, which the
    /// client never sends through a proxy, it stands in the server's place.
    ///
    /// Call it before anything that may start another thread, since it sets an environment variable.
    pub async fn start(url: &str) -> Result<Relay, Failure> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let here = format!("http://{}", listener.local_addr()?);
        let target = url
            .strip_prefix("http://")
            .map(|host| host.trim_end_matches('/').to_owned());
        let url = if target.is_some() {
            here
        } else {
            // SAFETY: the runtime has one thread, and nothing has started another yet.
            unsafe { std::env::set_var("HTTPS_PROXY", here) };
            url.to_owned()
        };
        let state = Arc::<Mutex<State>>::default();
        let shared = state.clone();
        tokio::spawn(async move {
            while let Ok((client, _)) = listener.accept().await {
                let (target, state) = (target.clone(), shared.clone());
                // A connection that fails is seen by the client, whose request fails with it.
                tokio::spawn(async move { carry(client, target, &state).await });
            }
        });
        Ok(Relay { url, state })
    }

    /// Breaks the connection that carries the next bytes once `bytes` more have passed that `way`.
    pub fn cut_after(&self, way: Way, bytes: u64) {
        locked(&self.state).cut = Some((way, bytes));
    }

    /// Whether a connection is still to be broken. Forgets that it is.
    pub fn take_cut(&self) -> bool {
        locked(&self.state).cut.take().is_some()
    }

    /// The bytes that passed to the server and from it.
    pub fn passed(&self) -> (u64, u64) {
        let state = locked(&self.state);
        (state.up, state.down)
    }
}

/// Carries one connection until both ends are done, or it is broken.
async fn carry(
    mut client: TcpStream,
    target: Option<String>,
    state: &Mutex<State>,
) -> std::io::Result<()> {
    let target = match target {
        Some(target) => target,
        None => {
            let target = asked_for(&mut client).await?;
            client.write_all(b"HTTP/1.1 200 OK\r\n\r\n").await?;
            target
        }
    };
    let mut server = TcpStream::connect(target).await?;
    client.set_nodelay(true)?;
    server.set_nodelay(true)?;
    let (from_client, to_client) = client.split();
    let (from_server, to_server) = server.split();
    // Where one fails the other is dropped, and both connections with it.
    tokio::try_join!(
        pass(Way::Up, from_client, to_server, state),
        pass(Way::Down, from_server, to_client, state),
    )?;
    Ok(())
}

/// The host and port that a client asks a proxy for, with its request read to the end.
async fn asked_for(client: &mut TcpStream) -> std::io::Result<String> {
    let mut head = Vec::new();
    while !head.ends_with(b"\r\n\r\n") && head.len() < 8 << 10 {
        head.push(client.read_u8().await?);
    }
    let head = String::from_utf8_lossy(&head);
    let mut words = head.split(' ');
    match (words.next(), words.next()) {
        (Some("CONNECT"), Some(target)) => Ok(target.to_owned()),
        _ => Err(std::io::Error::other("not a CONNECT")),
    }
}

async fn pass(
    way: Way,
    mut from: impl AsyncReadExt + Unpin,
    mut to: impl AsyncWriteExt + Unpin,
    state: &Mutex<State>,
) -> std::io::Result<()> {
    let mut buffer = vec![0; 16 << 10];
    loop {
        let mut n = from.read(&mut buffer).await?;
        if n == 0 {
            return to.shutdown().await;
        }
        let mut breaks = false;
        {
            let mut state = locked(state);
            if let Some((cut, left)) = &mut state.cut
                && *cut == way
            {
                breaks = n as u64 >= *left;
                n = n.min(*left as usize);
                *left -= n as u64;
            }
            if breaks {
                state.cut = None;
            }
            match way {
                Way::Up => state.up += n as u64,
                Way::Down => state.down += n as u64,
            }
        }
        to.write_all(&buffer[..n]).await?;
        if breaks {
            return Err(std::io::Error::other("broken on purpose"));
        }
    }
}
