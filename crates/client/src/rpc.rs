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
        // A body this version cannot read, or whose code and fallback it does not know, is a
        // refusal all the same.
        let code = serde_json::from_slice::<ErrorBody>(&response.body)
            .map_or(ErrorCode::Unknown, |body| body.acted_on());
        Err(match code {
            ErrorCode::StaleRequest => Error::ClockSkew,
            // A gateway before the server states its own rate limit by the status alone.
            ErrorCode::Unknown if response.status == ErrorCode::RateLimited.status() => {
                Error::Server {
                    status: response.status,
                    code: ErrorCode::RateLimited,
                }
            }
            code => Error::Server {
                status: response.status,
                code,
            },
        })
    }

    /// The server's capabilities, refusing a server that does not serve this client's protocol
    /// version.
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
            .filter(|(name, _)| name.eq_ignore_ascii_case("date"))
            .find_map(|(_, value)| http_date(value))
            .map(|server| {
                i64::try_from(now).unwrap_or(i64::MAX) - i64::try_from(server).unwrap_or(i64::MAX)
            });
        let caps: Capabilities = json(&response.body, "capabilities are not the documented JSON")?;
        if caps.serves(PROTOCOL_VERSION) {
            return Ok((caps, offset));
        }
        let mut served = caps.protocol_versions.iter().copied();
        if caps.protocol_version > PROTOCOL_VERSION && served.all(|v| v > PROTOCOL_VERSION) {
            return Err(Error::NewerProtocol {
                server: caps.protocol_version,
                client: PROTOCOL_VERSION,
            });
        }
        Err(Error::MalformedResponse(
            "capabilities name no protocol version this client speaks, and one older than it",
        ))
    }
}

/// The unix time of an HTTP date in the form servers send, `Sun, 06 Nov 1994 08:49:37 GMT`
/// (IMF-fixdate); `None` for any other text, and for a date that never was or whose weekday is
/// not its own.
pub(crate) fn http_date(value: &str) -> Option<u64> {
    const MONTHS: [&str; 12] = [
        "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec",
    ];
    const WEEKDAYS: [&str; 7] = ["Thu,", "Fri,", "Sat,", "Sun,", "Mon,", "Tue,", "Wed,"];
    let parts: Vec<&str> = value.split_ascii_whitespace().collect();
    let [weekday, day, month, year, time, "GMT"] = parts[..] else {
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
    let leap = year % 4 == 0 && (year % 100 != 0 || year % 400 == 0);
    let month_days = match month {
        2 if leap => 29,
        2 => 28,
        4 | 6 | 9 | 11 => 30,
        _ => 31,
    };
    if clock.next().is_some()
        || year < 1970
        || !(1..=month_days).contains(&day)
        || hour > 23
        || minute > 59
        || second > 59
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
    if WEEKDAYS[(days % 7) as usize] != weekday {
        return None;
    }
    Some(days * 86_400 + hour * 3_600 + minute * 60 + second)
}

pub(crate) fn json<V: DeserializeOwned>(body: &[u8], what: &'static str) -> Result<V, Error> {
    serde_json::from_slice(body).map_err(|_| Error::MalformedResponse(what))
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
            ("Mon, 06 Nov 1994 08:49:37 GMT", None),
            ("Sun 06 Nov 1994 08:49:37 GMT", None),
            ("Wed, 31 Dec 1969 23:59:60 GMT", None),
            ("Sun, 06 Nov 1994 08:49:60 GMT", None),
            ("Mon, 29 Feb 2100 00:00:00 GMT", None),
            ("Mon, 01 Mar 2100 00:00:00 GMT", Some(4_107_542_400)),
            ("Fri, 31 Feb 2023 00:00:00 GMT", None),
            ("Sat, 31 Apr 2027 00:00:00 GMT", None),
            ("Fri, 31 Dec 9999 23:59:59 GMT", Some(253_402_300_799)),
            ("", None),
        ] {
            assert_eq!(http_date(text), unix, "{text}");
        }
    }
}
