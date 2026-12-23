//! Defaults apply only to absent settings. A typo in a replay command must fail
//! instead of silently exercising a different history.
use std::env::{VarError, var};
use std::str::FromStr;

pub fn number<T: FromStr>(name: &str) -> Option<T> {
    match var(name) {
        Ok(s) => Some(
            s.parse()
                .unwrap_or_else(|_| panic!("invalid {name}: {s:?}")),
        ),
        Err(VarError::NotPresent) => None,
        Err(VarError::NotUnicode(s)) => panic!("invalid {name}: {s:?}"),
    }
}

pub fn count(name: &str, default: usize) -> usize {
    let n = number(name).unwrap_or(default);
    assert!(n > 0, "{name} must be positive");
    n
}

/// Iterate by offset so a replay starting at u64::MAX still runs the requested cases.
pub fn seeds(first: u64, count: usize) -> impl Iterator<Item = u64> {
    (0..count).map(move |i| first.wrapping_add(i as u64))
}
