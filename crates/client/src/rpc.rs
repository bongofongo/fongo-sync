//! Signed requests and the checks every response gets.

use fongo_sync_protocol::api::{
    BINARY_CONTENT_TYPE, CAPABILITIES_PATH, Capabilities, ErrorBody, ErrorCode,
};
use fongo_sync_protocol::{PROTOCOL_VERSION, SigningKey, random_request_nonce, sign_request};
use serde::de::DeserializeOwned;

use crate::error::Error;
use crate::transport::{Method, Request, Response, Transport};

pub(crate) const JSON_CONTENT_TYPE: &str = "application/json";

pub(crate) struct Rpc<'a, T, N> {
    pub(crate) transport: &'a T,
    pub(crate) now: &'a N,
}

pub(crate) enum Body {
    Empty,
    Json(Vec<u8>),
    Binary(Vec<u8>),
}

impl<T: Transport, N: Fn() -> u64 + Sync> Rpc<'_, T, N> {
    /// Sends one request, signed by `signer` when given, and returns the body of a 2xx response.
    pub(crate) async fn call(
        &self,
        method: Method,
        target: String,
        body: Body,
        signer: Option<&SigningKey>,
    ) -> Result<Vec<u8>, Error> {
        Ok(self.exchange(method, target, body, signer).await?.body)
    }

    /// [`Rpc::call`], returning the whole 2xx response.
    async fn exchange(
        &self,
        method: Method,
        target: String,
        body: Body,
        signer: Option<&SigningKey>,
    ) -> Result<Response, Error> {
        let (content_type, body) = match body {
            Body::Empty => (None, Vec::new()),
            Body::Json(body) => (Some(JSON_CONTENT_TYPE), body),
            Body::Binary(body) => (Some(BINARY_CONTENT_TYPE), body),
        };
        let mut headers = Vec::with_capacity(5);
        if let Some(content_type) = content_type {
            headers.push(("content-type", content_type.to_owned()));
        }
        if let Some(key) = signer {
            let nonce = random_request_nonce().map_err(|_| Error::Randomness)?;
            let auth = sign_request(key, method.as_str(), &target, &body, (self.now)(), nonce);
            headers.extend(auth.headers());
        }
        let request = Request {
            method,
            target,
            headers,
            body,
        };
        let response = self
            .transport
            .send(request)
            .await
            .map_err(Error::Transport)?;
        if (200..300).contains(&response.status) {
            return Ok(response);
        }
        let code = serde_json::from_slice::<ErrorBody>(&response.body)
            .map_or(ErrorCode::Unknown, |body| body.code);
        Err(match code {
            ErrorCode::StaleRequest => Error::ClockSkew,
            code => Error::Server {
                status: response.status,
                code,
            },
        })
    }

    /// The server's capabilities, refusing a server that speaks another protocol version.
    pub(crate) async fn capabilities(&self) -> Result<Capabilities, Error> {
        Ok(self.capabilities_and_offset().await?.0)
    }

    /// [`Rpc::capabilities`], with this device's clock less the server's in seconds where the
    /// answer has a `Date` header this client reads.
    pub(crate) async fn capabilities_and_offset(
        &self,
    ) -> Result<(Capabilities, Option<i64>), Error> {
        let response = self
            .exchange(Method::Get, CAPABILITIES_PATH.to_owned(), Body::Empty, None)
            .await?;
        let now = (self.now)();
        let offset = response
            .headers
            .iter()
            .find(|(name, _)| name.eq_ignore_ascii_case("date"))
            .and_then(|(_, value)| http_date(value))
            .map(|server| {
                i64::try_from(now).unwrap_or(i64::MAX) - i64::try_from(server).unwrap_or(i64::MAX)
            });
        let caps: Capabilities = json(&response.body, "capabilities are not the documented JSON")?;
        if caps.protocol_version > PROTOCOL_VERSION {
            return Err(Error::NewerProtocol {
                server: caps.protocol_version,
                client: PROTOCOL_VERSION,
            });
        }
        if caps.protocol_version < PROTOCOL_VERSION {
            return Err(Error::MalformedResponse(
                "capabilities name a protocol version older than the first",
            ));
        }
        Ok((caps, offset))
    }
}

/// The unix time of an HTTP date in the form servers send, `Sun, 06 Nov 1994 08:49:37 GMT`
/// (IMF-fixdate); `None` for any other text.
pub(crate) fn http_date(value: &str) -> Option<u64> {
    const MONTHS: [&str; 12] = [
        "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec",
    ];
    let parts: Vec<&str> = value.split_ascii_whitespace().collect();
    let [_, day, month, year, time, "GMT"] = parts[..] else {
        return None;
    };
    let number = |text: &str, digits: usize| {
        (text.len() == digits && text.bytes().all(|b| b.is_ascii_digit()))
            .then(|| text.parse::<u64>().ok())
            .flatten()
    };
    let day = number(day, 2)?;
    let month = MONTHS.iter().position(|m| *m == month)? as u64 + 1;
    let year = number(year, 4)?;
    let mut clock = time.split(':');
    let (hour, minute, second) = (
        number(clock.next()?, 2)?,
        number(clock.next()?, 2)?,
        number(clock.next()?, 2)?,
    );
    if clock.next().is_some()
        || year < 1970
        || !(1..=31).contains(&day)
        || hour > 23
        || minute > 59
        || second > 60
    {
        return None;
    }
    // Days since 1970-01-01 of a proleptic Gregorian date, counting years from March.
    let (y, m) = if month <= 2 {
        (year - 1, month + 9)
    } else {
        (year, month - 3)
    };
    let (era, of_era) = (y / 400, y % 400);
    let of_year = (153 * m + 2) / 5 + day - 1;
    let of_cycle = of_era * 365 + of_era / 4 - of_era / 100 + of_year;
    let days = (era * 146_097 + of_cycle).checked_sub(719_468)?;
    Some(days * 86_400 + hour * 3_600 + minute * 60 + second)
}

#[cfg(test)]
mod tests {
    use super::http_date;

    #[test]
    fn http_dates_read_as_unix_time() {
        for (text, unix) in [
            ("Thu, 01 Jan 1970 00:00:00 GMT", Some(0)),
            ("Sun, 06 Nov 1994 08:49:37 GMT", Some(784_111_777)),
            ("Tue, 29 Feb 2000 12:00:00 GMT", Some(951_825_600)),
            ("Thu, 10 Dec 2026 14:00:59 GMT", Some(1_796_911_259)),
            ("Wed, 31 Dec 1969 23:59:59 GMT", None),
            ("Sun, 06 Nov 1994 08:49:37 UTC", None),
            ("Sunday, 06-Nov-94 08:49:37 GMT", None),
            ("Sun Nov  6 08:49:37 1994", None),
            ("Sun, 6 Nov 1994 08:49:37 GMT", None),
            ("Sun, 06 Nov 1994 24:00:00 GMT", None),
            ("", None),
        ] {
            assert_eq!(http_date(text), unix, "{text}");
        }
    }
}

pub(crate) fn json<V: DeserializeOwned>(body: &[u8], what: &'static str) -> Result<V, Error> {
    serde_json::from_slice(body).map_err(|_| Error::MalformedResponse(what))
}
