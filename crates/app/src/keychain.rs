//! Where a device's secrets are kept when not in a file: the system's keychain, behind
//! [`Keychain`] so that tests use one in memory and never the user's own.

use std::collections::BTreeMap;
use std::sync::{Mutex, PoisonError};

use zeroize::Zeroizing;

/// Why a [`Keychain`] did not answer. A store's own errors can carry what it was given, so none
/// is kept: only which kind it was.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum KeychainError {
    /// There is no keychain to ask: none on this system, none built in, or no Secret Service on
    /// the session bus, as on a server or in a container.
    #[error("there is no keychain to ask")]
    Unavailable,
    /// The keychain answered and refused: locked, access denied, or a failure of its own.
    #[error("the keychain refused")]
    Failed,
}

/// A store of named secrets. Calls may block, on a prompt to unlock for one, so callers make
/// them off their executor.
pub trait Keychain: Send + Sync + 'static {
    fn get(&self, name: &str) -> Result<Option<Zeroizing<Vec<u8>>>, KeychainError>;
    fn set(&self, name: &str, secret: &[u8]) -> Result<(), KeychainError>;
    /// Removing what is not there is not an error.
    fn delete(&self, name: &str) -> Result<(), KeychainError>;
}

/// A keychain in memory, for tests: what it holds can be read back, to check that a secret went
/// there and nowhere else, and it can be made to fail.
#[derive(Default)]
pub struct MemoryKeychain {
    items: Mutex<BTreeMap<String, Zeroizing<Vec<u8>>>>,
    failing: Mutex<Option<KeychainError>>,
}

impl MemoryKeychain {
    pub fn new() -> MemoryKeychain {
        MemoryKeychain::default()
    }

    /// Makes every later call fail with `failing`, or answer again with `None`.
    pub fn fail(&self, failing: Option<KeychainError>) {
        *self.failing.lock().unwrap_or_else(PoisonError::into_inner) = failing;
    }

    /// The names of the items held.
    pub fn names(&self) -> Vec<String> {
        self.items().keys().cloned().collect()
    }

    fn items(&self) -> std::sync::MutexGuard<'_, BTreeMap<String, Zeroizing<Vec<u8>>>> {
        self.items.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn check(&self) -> Result<(), KeychainError> {
        match *self.failing.lock().unwrap_or_else(PoisonError::into_inner) {
            Some(failing) => Err(failing),
            None => Ok(()),
        }
    }
}

impl Keychain for MemoryKeychain {
    fn get(&self, name: &str) -> Result<Option<Zeroizing<Vec<u8>>>, KeychainError> {
        self.check()?;
        Ok(self.items().get(name).cloned())
    }

    fn set(&self, name: &str, secret: &[u8]) -> Result<(), KeychainError> {
        self.check()?;
        self.items()
            .insert(name.to_owned(), Zeroizing::new(secret.to_vec()));
        Ok(())
    }

    fn delete(&self, name: &str) -> Result<(), KeychainError> {
        self.check()?;
        self.items().remove(name);
        Ok(())
    }
}

/// The system's keychain: the login keychain on macOS, the Secret Service (GNOME Keyring,
/// KWallet) on Linux, and none elsewhere, where every call answers
/// [`KeychainError::Unavailable`]. Every item is filed under one service, the name the system's
/// keychain viewer shows for it.
#[cfg(feature = "system-keychain")]
pub struct SystemKeychain {
    service: String,
    store: Mutex<Option<std::sync::Arc<keyring_core::CredentialStore>>>,
}

#[cfg(feature = "system-keychain")]
impl SystemKeychain {
    pub fn new(service: impl Into<String>) -> SystemKeychain {
        SystemKeychain {
            service: service.into(),
            store: Mutex::new(None),
        }
    }

    /// The store, opened on first use. A failure to open is not kept, so that a keychain that
    /// starts later, such as a session bus that comes up after the application, is found by a
    /// later call.
    fn store(&self) -> Result<std::sync::Arc<keyring_core::CredentialStore>, KeychainError> {
        let mut store = self.store.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(open) = store.as_ref() {
            return Ok(open.clone());
        }
        let open = open_store()?;
        *store = Some(open.clone());
        Ok(open)
    }

    fn entry(&self, name: &str) -> Result<keyring_core::Entry, KeychainError> {
        self.store()?
            .build(&self.service, name, None)
            .map_err(|_| KeychainError::Failed)
    }
}

#[cfg(all(feature = "system-keychain", target_os = "macos"))]
fn open_store() -> Result<std::sync::Arc<keyring_core::CredentialStore>, KeychainError> {
    match apple_native_keyring_store::keychain::Store::new() {
        Ok(store) => Ok(store),
        Err(_) => Err(KeychainError::Unavailable),
    }
}

#[cfg(all(feature = "system-keychain", target_os = "linux"))]
fn open_store() -> Result<std::sync::Arc<keyring_core::CredentialStore>, KeychainError> {
    match zbus_secret_service_keyring_store::Store::new() {
        Ok(store) => Ok(store),
        Err(_) => Err(KeychainError::Unavailable),
    }
}

#[cfg(all(
    feature = "system-keychain",
    not(any(target_os = "macos", target_os = "linux"))
))]
fn open_store() -> Result<std::sync::Arc<keyring_core::CredentialStore>, KeychainError> {
    Err(KeychainError::Unavailable)
}

#[cfg(feature = "system-keychain")]
impl Keychain for SystemKeychain {
    fn get(&self, name: &str) -> Result<Option<Zeroizing<Vec<u8>>>, KeychainError> {
        match self.entry(name)?.get_secret() {
            Ok(secret) => Ok(Some(Zeroizing::new(secret))),
            Err(keyring_core::Error::NoEntry) => Ok(None),
            Err(_) => Err(KeychainError::Failed),
        }
    }

    fn set(&self, name: &str, secret: &[u8]) -> Result<(), KeychainError> {
        self.entry(name)?
            .set_secret(secret)
            .map_err(|_| KeychainError::Failed)
    }

    fn delete(&self, name: &str) -> Result<(), KeychainError> {
        match self.entry(name)?.delete_credential() {
            Ok(()) | Err(keyring_core::Error::NoEntry) => Ok(()),
            Err(_) => Err(KeychainError::Failed),
        }
    }
}
