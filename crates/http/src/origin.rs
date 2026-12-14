use std::fmt;
use std::net::Ipv4Addr;

use url::{Host, Url};

/// A server's origin, `scheme://host[:port]`, which request targets are appended to.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Origin(String);

/// Why an address is not a server's origin. It never repeats the address, which may hold
/// anything typed, a password among it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AddressError {
    NotAWebAddress,
    NotHttp,
    NoHost,
    Credentials,
    NotTheRoot,
}

impl fmt::Display for AddressError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "the server's address {}", self.reason())
    }
}

impl std::error::Error for AddressError {}

impl AddressError {
    /// The refusal as the end of a sentence about an address, for an application that names the
    /// address its own way: "the sync server's address" followed by this.
    pub fn reason(self) -> &'static str {
        match self {
            AddressError::NotAWebAddress => "is not a web address",
            AddressError::NotHttp => "must start with https:// or http://",
            AddressError::NoHost => "names no host",
            AddressError::Credentials => "must not carry a user name or password",
            AddressError::NotTheRoot => "must be the server's root, with nothing after the host",
        }
    }
}

/// Plain `http://` to a host that is neither this computer nor on a private network.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error(
    "the server's address must start with https://; plain http:// is only for this computer or a \
     private network"
)]
pub struct NeedsHttps;

impl Origin {
    /// Accepts an `http` or `https` address with nothing after the host but an optional `/`:
    /// requests are signed over their target as written, so a server under a further path
    /// cannot verify them. Surrounding whitespace is ignored, and the scheme and host are
    /// lowercased.
    pub fn parse(address: &str) -> Result<Origin, AddressError> {
        let Ok(url) = Url::parse(address.trim()) else {
            return Err(AddressError::NotAWebAddress);
        };
        if !matches!(url.scheme(), "http" | "https") {
            return Err(AddressError::NotHttp);
        }
        if url.host_str().is_none_or(str::is_empty) {
            return Err(AddressError::NoHost);
        }
        if !url.username().is_empty() || url.password().is_some() {
            return Err(AddressError::Credentials);
        }
        if url.path() != "/" || url.query().is_some() || url.fragment().is_some() {
            return Err(AddressError::NotTheRoot);
        }
        Ok(Origin(url.origin().ascii_serialization()))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// Refuses plain `http://` to a host that is neither this computer nor on a private
    /// network, judged by the address as written: `localhost`, or an IP address that is loopback,
    /// private (RFC 1918), link-local, an IPv6 unique local address (fc00::/7) or IPv6 link-local
    /// (fe80::/10). A name is not resolved, so `http://` to any other name is refused.
    pub fn require_secure(&self) -> Result<(), NeedsHttps> {
        let Ok(url) = Url::parse(&self.0) else {
            return Err(NeedsHttps);
        };
        let nearby = match url.host() {
            _ if url.scheme() == "https" => true,
            Some(Host::Domain(name)) => name == "localhost",
            Some(Host::Ipv4(ip)) => nearby_v4(ip),
            Some(Host::Ipv6(ip)) => match ip.to_ipv4_mapped() {
                Some(ip) => nearby_v4(ip),
                None => {
                    let first = ip.segments()[0];
                    ip.is_loopback() || first & 0xfe00 == 0xfc00 || first & 0xffc0 == 0xfe80
                }
            },
            None => false,
        };
        if nearby { Ok(()) } else { Err(NeedsHttps) }
    }

    /// `builder`, with no proxy for plain `http://`: such an address is on this computer or a
    /// private network, and a proxy would carry what is sent, unencrypted, out of it.
    pub fn configure(&self, builder: reqwest::ClientBuilder) -> reqwest::ClientBuilder {
        if self.0.starts_with("http://") {
            builder.no_proxy()
        } else {
            builder
        }
    }
}

fn nearby_v4(ip: Ipv4Addr) -> bool {
    ip.is_loopback() || ip.is_private() || ip.is_link_local()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_server_address_is_an_origin_and_a_refusal_never_repeats_it() {
        for (given, origin) in [
            ("https://sync.example.test", "https://sync.example.test"),
            ("https://sync.example.test/", "https://sync.example.test"),
            (
                "  https://Sync.Example.Test:8443/ ",
                "https://sync.example.test:8443",
            ),
            ("http://192.0.2.7:8080", "http://192.0.2.7:8080"),
        ] {
            assert_eq!(Origin::parse(given).unwrap().as_str(), origin, "{given}");
        }
        for (given, why) in [
            ("sync.example.test", AddressError::NotAWebAddress),
            ("ftp://sync.example.test", AddressError::NotHttp),
            (
                "https://reader:hunter2@sync.example.test",
                AddressError::Credentials,
            ),
            ("https://sync.example.test/app", AddressError::NotTheRoot),
            (
                "https://sync.example.test/?token=hunter2",
                AddressError::NotTheRoot,
            ),
            (
                "https://sync.example.test/#hunter2",
                AddressError::NotTheRoot,
            ),
            ("file:///hunter2", AddressError::NotHttp),
        ] {
            let refused = Origin::parse(given).unwrap_err();
            assert_eq!(refused, why, "{given}");
            let text = refused.to_string();
            assert!(
                !text.contains("hunter2") && !text.contains("example.test"),
                "{text}"
            );
            assert!(text.ends_with(refused.reason()), "{text}");
        }
    }

    /// Plain http only to this computer and private networks, judged by the address: each range's
    /// edges inside and just outside it.
    #[test]
    fn plain_http_is_accepted_only_for_this_computer_and_private_networks() {
        let v4 = |a, b, c, d| format!("http://{}:8080", Ipv4Addr::new(a, b, c, d));
        let accepted = [
            "https://sync.example.test".to_owned(),
            "https://192.0.2.7".to_owned(),
            "http://localhost:8080".to_owned(),
            "http://LOCALHOST".to_owned(),
            v4(127, 0, 0, 1),
            v4(127, 255, 255, 254),
            v4(10, 0, 0, 0),
            v4(10, 255, 255, 255),
            v4(172, 16, 0, 0),
            v4(172, 31, 255, 255),
            v4(192, 168, 0, 0),
            v4(192, 168, 255, 255),
            v4(169, 254, 0, 1),
            "http://[::1]:8080".to_owned(),
            "http://[fc00::1]".to_owned(),
            "http://[fdff:ffff::1]".to_owned(),
            "http://[fe80::1]".to_owned(),
            "http://[febf::1]".to_owned(),
            format!("http://[::ffff:{}]", Ipv4Addr::new(10, 1, 2, 3)),
        ];
        let refused = [
            "http://sync.example.test".to_owned(),
            "http://localhost.example.test".to_owned(),
            "http://192.0.2.7".to_owned(),
            "http://198.51.100.7:8080".to_owned(),
            v4(11, 0, 0, 1),
            v4(9, 255, 255, 255),
            v4(172, 15, 255, 255),
            v4(172, 32, 0, 0),
            v4(192, 167, 255, 255),
            v4(192, 169, 0, 0),
            v4(169, 253, 255, 255),
            v4(169, 255, 0, 0),
            v4(0, 0, 0, 0),
            v4(128, 0, 0, 1),
            "http://[2001:db8::1]".to_owned(),
            "http://[fbff::1]".to_owned(),
            "http://[fe00::1]".to_owned(),
            "http://[fec0::1]".to_owned(),
            "http://[::]".to_owned(),
            "http://[::ffff:192.0.2.1]".to_owned(),
        ];
        for given in &accepted {
            let origin = Origin::parse(given).unwrap();
            assert!(origin.require_secure().is_ok(), "{given}");
            assert!(crate::HttpTransport::new(origin).is_ok(), "{given}");
        }
        for given in &refused {
            let origin = Origin::parse(given).unwrap();
            assert_eq!(origin.require_secure(), Err(NeedsHttps), "{given}");
            assert!(NeedsHttps.to_string().contains("https://"));
            assert!(
                matches!(
                    crate::HttpTransport::new(origin),
                    Err(crate::BuildError::NeedsHttps(NeedsHttps))
                ),
                "{given}"
            );
        }
    }
}
