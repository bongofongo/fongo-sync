//! A natural key's text: the JSON array of its values, written here as SQLite 3.54.1's
//! `json_array` writes it and read here, so that the kernel keys a row by the same text whatever
//! SQLite is linked. The capture triggers still write a key in SQL, with the SQLite linked: where
//! that writes a real as other text, a key holding a real is refused ([`alike`]).
//!
//! A real is written as SQLite 3.54.1 writes it, `printf("%!0.17g")` through `sqlite3FpDecode`:
//! seventeen significant digits, less where fewer read back as the same real, by integer
//! arithmetic alone, so the text is the same on every platform.

use std::sync::OnceLock;

use fongo_sync_core::Value;

use crate::db::Db;
use crate::error::{Error, Result};

/// The text of a key holding `values`, or `None` where a value is one JSON does not hold: a blob,
/// a reference, or a real that is not a number. An endless real is written as SQLite writes it,
/// `9.0e+999` or `-9.0e+999`, which reads back as itself.
pub(crate) fn write(values: &[Value]) -> Option<String> {
    let mut out = String::from("[");
    for (i, v) in values.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        match v {
            Value::Null => out.push_str("null"),
            Value::Int(n) => out.push_str(&n.to_string()),
            Value::Real(r) if r.is_finite() => out.push_str(&real(*r)),
            Value::Real(r) if r.is_infinite() => {
                out.push_str(if *r > 0.0 { "9.0e+999" } else { "-9.0e+999" });
            }
            Value::Text(t) => string(&mut out, t),
            Value::Real(_) | Value::Blob(_) | Value::Ref(_) => return None,
        }
    }
    out.push(']');
    Some(out)
}

/// The values of a key's text, read as SQLite reads them out of JSON: a number with a fraction or
/// an exponent, or beyond the integers, is a real. `None` if it is not the text of a key.
pub(crate) fn read(text: &str) -> Option<Vec<Value>> {
    let mut r = Reader {
        bytes: text.as_bytes(),
        at: 0,
    };
    r.expect(b'[')?;
    let mut out = Vec::new();
    if r.peek() == Some(b']') {
        r.at += 1;
    } else {
        loop {
            out.push(r.value()?);
            match r.next()? {
                b',' => {}
                b']' => break,
                _ => return None,
            }
        }
    }
    (r.at == r.bytes.len()).then_some(out)
}

/// Whether the SQLite linked writes a real in JSON as this module does, read once from a fixed
/// set of reals that tell apart every way of writing one that SQLite has had.
pub(crate) fn alike(db: &Db) -> Result<bool> {
    static ALIKE: OnceLock<bool> = OnceLock::new();
    if let Some(alike) = ALIKE.get() {
        return Ok(*alike);
    }
    let mut alike = true;
    for chunk in probes().chunks(100) {
        let marks: Vec<String> = (1..=chunk.len()).map(|i| format!("?{i}")).collect();
        let values: Vec<Value> = chunk.iter().map(|r| Value::Real(*r)).collect();
        let rows = db.query(&format!("SELECT json_array({})", marks.join(", ")), &values)?;
        let written = rows.first().and_then(|r| match &r[0] {
            Value::Text(t) => Some(t.clone()),
            _ => None,
        });
        if written != write(&values) {
            alike = false;
            break;
        }
    }
    Ok(*ALIKE.get_or_init(|| alike))
}

/// [`Error::RealKeys`] for `collection`, naming the SQLite linked.
pub(crate) fn refused(collection: &str) -> Error {
    // SAFETY: the version string is static and NUL-terminated.
    let release = unsafe { std::ffi::CStr::from_ptr(libsqlite3_sys::sqlite3_libversion()) };
    Error::RealKeys {
        collection: collection.into(),
        release: release.to_string_lossy().into_owned(),
    }
}

/// The reals [`alike`] compares: each side of every rounding a release has written differently,
/// at every magnitude that changes how one is written, and the endless reals.
fn probes() -> Vec<f64> {
    let mut out = vec![
        0.1 + 0.2,
        1.0 / 3.0,
        2.0 / 3.0,
        -1.0 / 7.0,
        0.5,
        1.0,
        -0.0,
        100.0,
        1.1 * 1.1,
        0.07,
        4.35,
        std::f64::consts::PI,
        std::f64::consts::E,
        1e15 / 3.0,
        1e15 + 0.5,
        999999999999999.9,
        1733750000.123456,
        123456789012345680.0,
        9007199254740993.0,
        f64::MIN_POSITIVE,
        f64::MIN_POSITIVE / 3.0,
        5e-324,
        f64::MAX,
        -f64::MAX,
    ];
    for e in (-320..=308).step_by(7) {
        let p: f64 = format!("1e{e}").parse().expect("a power of ten");
        out.extend([p, next(p), prev(p), p * 1.5, p / 3.0]);
    }
    for e in (-1070..=1020).step_by(53) {
        let p = f64::from_bits(if e < -1022 {
            1u64 << (e + 1074)
        } else {
            ((e + 1023) as u64) << 52
        });
        out.extend([p, next(p), prev(p)]);
    }
    out.retain(|r| r.is_finite() && *r != 0.0);
    out.extend([-0.0, f64::INFINITY, f64::NEG_INFINITY]);
    out
}

fn next(r: f64) -> f64 {
    f64::from_bits(r.to_bits() + 1)
}

fn prev(r: f64) -> f64 {
    f64::from_bits(r.to_bits() - 1)
}

/// A JSON string, escaped as SQLite escapes one: a quote, a backslash and every control
/// character, and nothing else.
fn string(out: &mut String, text: &str) {
    out.push('"');
    for c in text.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\u{8}' => out.push_str("\\b"),
            '\t' => out.push_str("\\t"),
            '\n' => out.push_str("\\n"),
            '\u{c}' => out.push_str("\\f"),
            '\r' => out.push_str("\\r"),
            c if (c as u32) < 0x20 => out.push_str(&format!("\\u{:04x}", c as u32)),
            c => out.push(c),
        }
    }
    out.push('"');
}

struct Reader<'a> {
    bytes: &'a [u8],
    at: usize,
}

impl Reader<'_> {
    fn peek(&self) -> Option<u8> {
        self.bytes.get(self.at).copied()
    }

    fn next(&mut self) -> Option<u8> {
        let b = self.peek()?;
        self.at += 1;
        Some(b)
    }

    fn expect(&mut self, b: u8) -> Option<()> {
        (self.next()? == b).then_some(())
    }

    fn value(&mut self) -> Option<Value> {
        match self.peek()? {
            b'n' => {
                let rest = self.bytes.get(self.at..self.at + 4)?;
                self.at += 4;
                (rest == b"null").then_some(Value::Null)
            }
            b'"' => self.string().map(Value::Text),
            _ => self.number(),
        }
    }

    fn number(&mut self) -> Option<Value> {
        let start = self.at;
        while let Some(b) = self.peek() {
            if !matches!(b, b'0'..=b'9' | b'-' | b'+' | b'.' | b'e' | b'E') {
                break;
            }
            self.at += 1;
        }
        let text = std::str::from_utf8(&self.bytes[start..self.at]).ok()?;
        if text.is_empty() {
            return None;
        }
        if !text.contains(['.', 'e', 'E'])
            && let Ok(n) = text.parse::<i64>()
        {
            return Some(Value::Int(n));
        }
        text.parse::<f64>().ok().map(Value::Real)
    }

    fn string(&mut self) -> Option<String> {
        self.expect(b'"')?;
        let mut out: Vec<u8> = Vec::new();
        loop {
            match self.next()? {
                b'"' => return String::from_utf8(out).ok(),
                b'\\' => {
                    let c = match self.next()? {
                        b'"' => '"',
                        b'\\' => '\\',
                        b'/' => '/',
                        b'b' => '\u{8}',
                        b'f' => '\u{c}',
                        b'n' => '\n',
                        b'r' => '\r',
                        b't' => '\t',
                        b'u' => {
                            let high = self.hex4()?;
                            let code = if (0xd800..0xdc00).contains(&high) {
                                self.expect(b'\\')?;
                                self.expect(b'u')?;
                                let low = self.hex4()?;
                                if !(0xdc00..0xe000).contains(&low) {
                                    return None;
                                }
                                0x10000 + ((high - 0xd800) << 10) + (low - 0xdc00)
                            } else {
                                high
                            };
                            char::from_u32(code)?
                        }
                        _ => return None,
                    };
                    let mut buf = [0u8; 4];
                    out.extend_from_slice(c.encode_utf8(&mut buf).as_bytes());
                }
                b => out.push(b),
            }
        }
    }

    fn hex4(&mut self) -> Option<u32> {
        let digits = std::str::from_utf8(self.bytes.get(self.at..self.at + 4)?).ok()?;
        self.at += 4;
        u32::from_str_radix(digits, 16).ok()
    }
}

/// A finite real as SQLite 3.54.1's JSON writes it: `printf("%!0.17g")`.
pub(crate) fn real(r: f64) -> String {
    let d = decode(r);
    let mut out = String::new();
    if d.negative {
        out.push('-');
    }
    let digits = d.digits.as_bytes();
    let n = digits.len() as i32;
    let exponent = d.point - 1;
    if (-4..=16).contains(&exponent) {
        if exponent < 0 {
            out.push_str("0.");
            out.extend(std::iter::repeat_n('0', (-1 - exponent) as usize));
            out.push_str(&d.digits);
        } else {
            let whole = (exponent + 1).min(n) as usize;
            out.push_str(&d.digits[..whole]);
            out.extend(std::iter::repeat_n(
                '0',
                (exponent + 1 - whole as i32) as usize,
            ));
            out.push('.');
            if whole < digits.len() {
                out.push_str(&d.digits[whole..]);
            } else {
                out.push('0');
            }
        }
    } else {
        out.push_str(&d.digits[..1]);
        out.push('.');
        if n > 1 {
            out.push_str(&d.digits[1..]);
        } else {
            out.push('0');
        }
        out.push('e');
        out.push(if exponent < 0 { '-' } else { '+' });
        let e = exponent.unsigned_abs();
        if e >= 100 {
            out.push_str(&e.to_string());
        } else {
            out.push_str(&format!("{e:02}"));
        }
    }
    out
}

/// A real's significant digits, with no trailing zero, and where its decimal point falls.
struct Decoded {
    negative: bool,
    digits: String,
    point: i32,
}

/// `sqlite3FpDecode(r, 17, 20)` of SQLite 3.54.1 for a finite `r`: seventeen significant digits,
/// rounded half up, or the fewest of fifteen or sixteen that read back as `r` where the
/// seventeen end in two nines or three zeros past the fourteenth.
fn decode(r: f64) -> Decoded {
    let negative = r < 0.0;
    let r = r.abs();
    if r == 0.0 {
        return Decoded {
            negative,
            digits: "0".into(),
            point: 1,
        };
    }
    let mut v = r.to_bits();
    let mut e = ((v >> 52) & 0x7ff) as i32;
    v &= 0x000f_ffff_ffff_ffff;
    if e == 0 {
        let shift = v.leading_zeros() as i32;
        v <<= shift;
        e = -1074 - shift;
    } else {
        v = (v << 11) | (1u64 << 63);
        e -= 1086;
    }
    let (v, exp) = fp2convert10(v, e, 18);
    let mut z: Vec<u8> = v.to_string().into_bytes();
    let mut n = z.len() as i32;
    let mut point = n + exp;
    let mut round = 17;
    if round < n {
        let at = |z: &[u8], k: i32| z[k as usize];
        if at(&z, 15) == b'9' && at(&z, 14) == b'9' {
            let mut jj = 14;
            while jj > 0 && at(&z, jj - 1) == b'9' {
                jj -= 1;
            }
            let shorter = if jj == 0 {
                1
            } else {
                (0..jj).fold(0u64, |acc, k| acc * 10 + u64::from(at(&z, k) - b'0')) + 1
            };
            if r == fp10convert2(shorter, exp + n - jj) {
                round = jj + 1;
            }
        } else if point >= n || (at(&z, 15) == b'0' && at(&z, 14) == b'0' && at(&z, 13) == b'0') {
            let mut jj = 13;
            while at(&z, jj - 1) == b'0' {
                jj -= 1;
            }
            let shorter = (0..jj).fold(0u64, |acc, k| acc * 10 + u64::from(at(&z, k) - b'0'));
            if r == fp10convert2(shorter, exp + n - jj) {
                round = jj + 1;
            }
        }
        n = round;
        if z[round as usize] >= b'5' {
            let mut j = (round - 1) as usize;
            loop {
                z[j] += 1;
                if z[j] <= b'9' {
                    break;
                }
                z[j] = b'0';
                if j == 0 {
                    z.insert(0, b'1');
                    n += 1;
                    point += 1;
                    break;
                }
                j -= 1;
            }
        }
    }
    while n > 1 && z[(n - 1) as usize] == b'0' {
        n -= 1;
    }
    z.truncate(n as usize);
    Decoded {
        negative,
        digits: String::from_utf8(z).expect("ascii digits"),
        point,
    }
}

const BASE: [u64; 27] = [
    0x8000000000000000,
    0xa000000000000000,
    0xc800000000000000,
    0xfa00000000000000,
    0x9c40000000000000,
    0xc350000000000000,
    0xf424000000000000,
    0x9896800000000000,
    0xbebc200000000000,
    0xee6b280000000000,
    0x9502f90000000000,
    0xba43b74000000000,
    0xe8d4a51000000000,
    0x9184e72a00000000,
    0xb5e620f480000000,
    0xe35fa931a0000000,
    0x8e1bc9bf04000000,
    0xb1a2bc2ec5000000,
    0xde0b6b3a76400000,
    0x8ac7230489e80000,
    0xad78ebc5ac620000,
    0xd8d726b7177a8000,
    0x878678326eac9000,
    0xa968163f0a57b400,
    0xd3c21bcecceda100,
    0x84595161401484a0,
    0xa56fa5b99019a5c8,
];

const SCALE: [u64; 26] = [
    0x8049a4ac0c5811ae,
    0xcf42894a5dce35ea,
    0xa76c582338ed2621,
    0x873e4f75e2224e68,
    0xda7f5bf590966848,
    0xb080392cc4349dec,
    0x8e938662882af53e,
    0xe65829b3046b0afa,
    0xba121a4650e4ddeb,
    0x964e858c91ba2655,
    0xf2d56790ab41c2a2,
    0xc428d05aa4751e4c,
    0x9e74d1b791e07e48,
    0xcccccccccccccccc,
    0xcecb8f27f4200f3a,
    0xa70c3c40a64e6c51,
    0x86f0ac99b4e8dafd,
    0xda01ee641a708de9,
    0xb01ae745b101e9e4,
    0x8e41ade9fbebc27d,
    0xe5d3ef282a242e81,
    0xb9a74a0637ce2ee1,
    0x95f83d0a1fb69cd9,
    0xf24a01a73cf2dccf,
    0xc3b8358109e84f07,
    0x9e19db92b4e31ba9,
];

const SCALE_LO: [u32; 26] = [
    0x205b896d, 0x52064cad, 0xaf2af2b8, 0x5a7744a7, 0xaf39a475, 0xbd8d794e, 0x547eb47b, 0x0cb4a5a3,
    0x92f34d62, 0x3a6a07f9, 0xfae27299, 0xaa97e14c, 0x775ea265, 0xcccccccc, 0x00000000, 0x999090b6,
    0x69a028bb, 0xe80e6f48, 0x5ec05dd0, 0x14588f14, 0x8f1668c9, 0x6d953e2c, 0x4abdaf10, 0xbc633b39,
    0x0a862f81, 0x6c07a2c2,
];

fn mul128(a: u64, b: u64) -> (u64, u64) {
    let r = u128::from(a) * u128::from(b);
    ((r >> 64) as u64, r as u64)
}

fn mul160(a: u64, a_lo: u32, b: u64) -> (u64, u32) {
    let mut r = u128::from(a) * u128::from(b);
    r = r.wrapping_add((u128::from(a_lo) * u128::from(b)) >> 32);
    ((r >> 64) as u64, ((r >> 32) & 0xffff_ffff) as u32)
}

/// 10 to the power `p`, for `p` in -348..=347, as 96 significant bits: the high 64 and the
/// low 32.
fn power_of_ten(p: i32) -> (u64, u32) {
    let (g, n) = if p < 0 {
        if p == -1 {
            return (SCALE[13], SCALE_LO[13]);
        }
        let (g, n) = (p / 27, p % 27);
        if n != 0 { (g - 1, n + 27) } else { (g, n) }
    } else if p < 27 {
        return (BASE[p as usize], 0);
    } else {
        (p / 27, p % 27)
    };
    let at = (g + 13) as usize;
    let s = SCALE[at];
    if n == 0 {
        return (s, SCALE_LO[at]);
    }
    let (mut x, mut lo) = mul160(s, SCALE_LO[at], BASE[n as usize]);
    if (1u64 << 63) & x == 0 {
        x = (x << 1) | u64::from((lo >> 31) & 1);
        lo = (lo << 1) | 1;
    }
    (x, lo)
}

fn pwr10to2(p: i32) -> i32 {
    (p * 108853) >> 15
}

fn pwr2to10(p: i32) -> i32 {
    (p * 78913) >> 18
}

/// `m * 2^e` as an `n`-digit integer and a power of ten.
fn fp2convert10(m: u64, e: i32, n: i32) -> (u64, i32) {
    let p = n - 1 - pwr2to10(e + 63);
    let (pw, _) = power_of_ten(p);
    let (mut h, _) = mul128(m, pw);
    let shift = -(e + pwr10to2(p) + 2);
    let d = if n == 18 {
        h >>= shift;
        (h.wrapping_add((h << 1) & 2)) >> 1
    } else {
        h >> (shift + 1)
    };
    (d, -p)
}

/// `d * 10^p` as the nearest real.
fn fp10convert2(d: u64, p: i32) -> f64 {
    if p < -348 {
        return 0.0;
    }
    if p > 347 {
        return f64::INFINITY;
    }
    let b = 64 - d.leading_zeros() as i32;
    let lp = pwr10to2(p);
    let mut e = 53 - b - lp;
    if e > 1074 {
        if e >= 1130 {
            return 0.0;
        }
        e = 1074;
    }
    let s = -(e - (64 - b) + lp + 3);
    let (mut high, mut low) = power_of_ten(p);
    if low != 0 {
        high = high.wrapping_add(1);
        low = !low;
    }
    let x = if b == 64 { d } else { d << (64 - b) };
    let (mut hi, lo) = mul128(x, high);
    let mid1 = (lo >> 32) as u32;
    let mut sticky = 1u64;
    let mask = if s == 64 { u64::MAX } else { (1u64 << s) - 1 };
    if hi & mask == 0 {
        let (h2, _) = mul128(x, u64::from(low) << 32);
        let mid2 = (h2 >> 32) as u32;
        sticky = u64::from(mid1.wrapping_sub(mid2) > 1);
        hi = hi.wrapping_sub(u64::from(mid1 < mid2));
    }
    let mut u = (hi >> s) | sticky;
    let adj = i32::from(u >= (1u64 << 55) - 2);
    if adj != 0 {
        u = (u >> adj) | (u & 1);
        e -= adj;
    }
    let mut m = (u + 1 + ((u >> 2) & 1)) >> 2;
    if e <= -972 {
        return f64::INFINITY;
    }
    if m & (1u64 << 52) != 0 {
        m = (m & !(1u64 << 52)) | (((1075 - e) as u64) << 52);
    }
    f64::from_bits(m)
}

#[cfg(test)]
mod tests {
    use std::ffi::{CStr, c_int};
    use std::ptr;

    use fongo_sync_core::Value;
    use libsqlite3_sys as ffi;

    use super::{probes, read, real, write};

    /// `json_array` of the SQLite linked, over a connection of its own.
    struct Linked {
        db: *mut ffi::sqlite3,
        stmts: Vec<*mut ffi::sqlite3_stmt>,
    }

    impl Linked {
        fn new() -> Linked {
            let mut db = ptr::null_mut();
            // SAFETY: a fresh in-memory database, used by this thread only.
            assert_eq!(
                unsafe { ffi::sqlite3_open(c":memory:".as_ptr(), &mut db) },
                0
            );
            Linked {
                db,
                stmts: Vec::new(),
            }
        }

        /// The text `json_array` writes for `values`.
        fn json(&mut self, values: &[Value]) -> String {
            let n = values.len();
            while self.stmts.len() < n + 1 {
                let k = self.stmts.len();
                let marks: Vec<String> = (1..=k).map(|i| format!("?{i}")).collect();
                let sql = std::ffi::CString::new(format!("SELECT json_array({})", marks.join(",")))
                    .unwrap();
                let mut stmt = ptr::null_mut();
                // SAFETY: the connection is open; the statement is finalized on drop.
                let rc = unsafe {
                    ffi::sqlite3_prepare_v2(self.db, sql.as_ptr(), -1, &mut stmt, ptr::null_mut())
                };
                assert_eq!(rc, 0);
                self.stmts.push(stmt);
            }
            let stmt = self.stmts[n];
            // SAFETY: the statement is prepared and bound within its parameter count; text is
            // copied by SQLite (SQLITE_TRANSIENT).
            unsafe {
                for (i, v) in values.iter().enumerate() {
                    let i = i as c_int + 1;
                    match v {
                        Value::Null => ffi::sqlite3_bind_null(stmt, i),
                        Value::Int(x) => ffi::sqlite3_bind_int64(stmt, i, *x),
                        Value::Real(x) => ffi::sqlite3_bind_double(stmt, i, *x),
                        Value::Text(t) => ffi::sqlite3_bind_text(
                            stmt,
                            i,
                            t.as_ptr().cast(),
                            t.len() as c_int,
                            ffi::SQLITE_TRANSIENT(),
                        ),
                        _ => unreachable!(),
                    };
                }
                assert_eq!(ffi::sqlite3_step(stmt), ffi::SQLITE_ROW);
                let text = CStr::from_ptr(ffi::sqlite3_column_text(stmt, 0).cast())
                    .to_str()
                    .unwrap()
                    .to_string();
                ffi::sqlite3_reset(stmt);
                text
            }
        }

        /// Whether the SQLite linked writes the reals [`super::alike`] compares as this module.
        fn alike(&mut self) -> bool {
            probes().into_iter().all(|r| {
                let values = [Value::Real(r)];
                Some(self.json(&values)) == write(&values)
            })
        }
    }

    impl Drop for Linked {
        fn drop(&mut self) {
            // SAFETY: each statement and the connection were made by this value.
            unsafe {
                for s in &self.stmts {
                    ffi::sqlite3_finalize(*s);
                }
                ffi::sqlite3_close(self.db);
            }
        }
    }

    const SPLITMIX_STEP: u64 = 0x9E37_79B9_7F4A_7C15;

    fn splitmix(state: &mut u64) -> u64 {
        *state = state.wrapping_add(SPLITMIX_STEP);
        let mut z = *state;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    /// Half uniform bit patterns, half decimals of one to seventeen digits as people write
    /// them; `None` for a pattern that is not a finite real.
    fn drawn(state: &mut u64, i: u64) -> Option<f64> {
        let x = splitmix(state);
        let r = if i.is_multiple_of(2) {
            f64::from_bits(x)
        } else {
            let digits = 1 + (x % 17) as u32;
            let m = (x >> 8) % 10u64.pow(digits);
            let e = ((x >> 60) as i32) - 8 - digits as i32 + ((x >> 40) % 40) as i32 - 20;
            format!("{m}e{e}").parse::<f64>().unwrap()
        };
        r.is_finite().then_some(r)
    }

    /// Reals at every edge of how one is written: every power of two and ten with neighbours,
    /// the halves and nines either side of a rounding, and integers about 2^53.
    fn edges() -> Vec<f64> {
        let mut v = vec![
            0.0,
            -0.0,
            f64::MAX,
            f64::MIN,
            f64::MIN_POSITIVE,
            f64::EPSILON,
        ];
        for bits in [1u64, 2, 3, 0x000f_ffff_ffff_ffff, 0x0010_0000_0000_0000] {
            v.extend([f64::from_bits(bits), -f64::from_bits(bits)]);
        }
        for e in 0..2047u64 {
            for m in [
                0u64,
                1,
                2,
                0x000f_ffff_ffff_fffe,
                0x000f_ffff_ffff_ffff,
                1 << 51,
            ] {
                v.push(f64::from_bits((e << 52) | m));
            }
        }
        for p in -330..=310 {
            if let Ok(x) = format!("1e{p}").parse::<f64>() {
                for d in -3i64..=3 {
                    v.push(f64::from_bits((x.to_bits() as i64 + d) as u64));
                }
            }
            for m in [
                "9.9999999999999999",
                "9.99999999999999",
                "5",
                "4.9999999999999999",
                "1.5",
                "2.5",
            ] {
                if let Ok(x) = format!("{m}e{p}").parse::<f64>() {
                    v.extend([
                        x,
                        f64::from_bits(x.to_bits() + 1),
                        f64::from_bits(x.to_bits().wrapping_sub(1)),
                    ]);
                }
            }
        }
        for k in 0..200_000i64 {
            v.push((9_007_199_254_740_992i64 - 100_000 + k) as f64);
            v.extend([k as f64 / 4.0, k as f64 / 100.0, k as f64 / 3.0]);
        }
        v.retain(|r| r.is_finite());
        v
    }

    /// What SQLite 3.54.1's `json_array` writes for each.
    const WRITTEN: [(u64, &str); 39] = [
        (0x3fd3333333333334, "0.30000000000000004"),
        (0x3fd5555555555555, "0.33333333333333332"),
        (0x3fe5555555555555, "0.66666666666666663"),
        (0xbfc2492492492492, "-0.14285714285714285"),
        (0x3fe0000000000000, "0.5"),
        (0x3ff0000000000000, "1.0"),
        (0x8000000000000000, "0.0"),
        (0x4059000000000000, "100.0"),
        (0x430c6bf526340000, "1000000000000000.0"),
        (0x4341c37937e08000, "10000000000000000.0"),
        (0x4376345785d8a000, "1.0e+17"),
        (0x444b1ae4d6e2ef50, "1.0e+21"),
        (0x4480f0cf064dd592, "1.0e+22"),
        (0x437b69b4ba630f35, "1.2345678901234568e+17"),
        (0x4340000000000000, "9007199254740992.0"),
        (0x3f1a36e2eb1c432d, "0.0001"),
        (0x3ee4f8b588e368f1, "1.0e-05"),
        (0x3f202c9dedbc309d, "0.0001234"),
        (0x0000000000000001, "4.9406564584124654e-324"),
        (0x0010000000000000, "2.2250738585072014e-308"),
        (0x7fefffffffffffff, "1.7976931348623157e+308"),
        (0xffefffffffffffff, "-1.7976931348623157e+308"),
        (0x400921fb54442d18, "3.1415926535897931"),
        (0x42f2f2a36ecd5555, "333333333333333.31"),
        (0x430c6bf526340004, "1000000000000000.5"),
        (0x430c6bf52633ffff, "999999999999999.88"),
        (0x4011666666666666, "4.35"),
        (0x3ff35c28f5c28f5d, "1.2100000000000002"),
        (0x3fb1eb851eb851ec, "0.07"),
        (0x41d9d5bb3c07e6b4, "1733750000.123456"),
        (0x43b0000000000000, "1.152921504606847e+18"),
        (0x7e37e43c8800759c, "1.0e+300"),
        (0x01a56e1fc2f8f359, "1.0e-300"),
        (0x44b52d02c7e14af6, "1.0e+23"),
        (0x3e8421f5f40d8376, "1.5e-07"),
        (0x40c81cd6c8b43958, "12345.678"),
        (0xc004000000000000, "-2.5"),
        (0x3fd3333333333333, "0.3"),
        (0x00000c45b24b441d, "6.666666666666811e-311"),
    ];

    /// The FNV-1a hash of SQLite 3.54.1's text for each of the first 200,000 reals drawn from
    /// seed 20261210, each followed by a newline: 199,945 of them are finite.
    const SAMPLE_HASH: u64 = 0xe799d9d7484600a8;

    #[test]
    fn reals_are_written_as_sqlite_3_54_1_writes_them() {
        for (bits, text) in WRITTEN {
            assert_eq!(real(f64::from_bits(bits)), text, "{bits:#018x}");
        }
        let mut linked = Linked::new();
        let alike = linked.alike();
        let mut state = 20261210u64;
        let (mut hash, mut count) = (0xcbf2_9ce4_8422_2325u64, 0);
        for i in 0..200_000 {
            let Some(r) = drawn(&mut state, i) else {
                continue;
            };
            count += 1;
            let text = format!("[{}]", real(r));
            for b in text.bytes().chain(*b"\n") {
                hash = (hash ^ u64::from(b)).wrapping_mul(0x0000_0100_0000_01b3);
            }
            if alike {
                assert_eq!(
                    text,
                    linked.json(&[Value::Real(r)]),
                    "{:#018x}",
                    r.to_bits()
                );
            }
        }
        assert_eq!((count, hash), (199_945, SAMPLE_HASH));
        if alike {
            for r in edges().into_iter().step_by(97) {
                assert_eq!(
                    format!("[{}]", real(r)),
                    linked.json(&[Value::Real(r)]),
                    "{:#018x}",
                    r.to_bits()
                );
            }
        }
    }

    #[test]
    fn a_key_reads_back_as_the_values_written() {
        let mut state = 7u64;
        for i in 0..200_000 {
            let Some(r) = drawn(&mut state, i) else {
                continue;
            };
            let values = vec![Value::Real(r), Value::Int(splitmix(&mut state) as i64)];
            let back = read(&write(&values).unwrap()).unwrap();
            assert_eq!(back.len(), 2);
            assert!(
                matches!(back[0], Value::Real(b) if b == r && (r == 0.0 || b.to_bits() == r.to_bits())),
                "{r:e}"
            );
            assert_eq!(back[1], values[1]);
        }
        assert_eq!(read("[1.0]"), Some(vec![Value::Real(1.0)]));
        assert_eq!(
            read("[9223372036854775807]"),
            Some(vec![Value::Int(i64::MAX)])
        );
        assert_eq!(
            read("[9223372036854775808]"),
            Some(vec![Value::Real(9223372036854775808.0)])
        );
        assert_eq!(read("[9.0e+999]"), Some(vec![Value::Real(f64::INFINITY)]));
        assert_eq!(
            read("[-9.0e+999]"),
            Some(vec![Value::Real(f64::NEG_INFINITY)])
        );
        assert_eq!(read("[]"), Some(Vec::new()));
        for bad in ["", "[", "[1,]", "[1] ", "[\"a]", "[nul]", "[1 2]", "1"] {
            assert_eq!(read(bad), None, "{bad}");
        }
        assert_eq!(
            write(&[Value::Real(f64::INFINITY), Value::Real(f64::NEG_INFINITY)]).as_deref(),
            Some("[9.0e+999,-9.0e+999]")
        );
        assert_eq!(write(&[Value::Real(f64::NAN)]), None);
        assert_eq!(write(&[Value::Blob(vec![1])]), None);
    }

    /// Text, integers and NULL are written as every SQLite release writes them, the one linked
    /// among them.
    #[test]
    fn text_integers_and_null_are_written_as_sqlite_writes_them() {
        let pool: Vec<char> = (0u32..0x20)
            .filter_map(char::from_u32)
            .chain("\"\\'/ aZ09{}[],:\u{7f}é中\u{2028}\u{feff}😀".chars())
            .collect();
        let mut linked = Linked::new();
        let mut state = 11u64;
        for _ in 0..20_000 {
            let n = 1 + (splitmix(&mut state) % 4) as usize;
            let values: Vec<Value> = (0..n)
                .map(|_| match splitmix(&mut state) % 4 {
                    0 => Value::Null,
                    1 => Value::Int(match splitmix(&mut state) % 3 {
                        0 => i64::MIN,
                        1 => i64::MAX,
                        _ => splitmix(&mut state) as i64 >> (splitmix(&mut state) % 64),
                    }),
                    _ => {
                        let len = (splitmix(&mut state) % 12) as usize;
                        Value::Text(
                            (0..len)
                                .map(|_| pool[(splitmix(&mut state) % pool.len() as u64) as usize])
                                .collect(),
                        )
                    }
                })
                .collect();
            let text = write(&values).unwrap();
            assert_eq!(text, linked.json(&values), "{values:?}");
            assert_eq!(read(&text), Some(values));
        }
    }

    const THREADS: u64 = 3;
    const PATTERNS: u64 = 1 << 32;

    // Divide each worker's original stream into contiguous ranges. Keep the
    // remainder even for a run with fewer draws than workers.
    fn worker_range(total: u64, worker: u64, part: u64, parts: u64) -> std::ops::Range<u64> {
        let count = total / THREADS + u64::from(worker < total % THREADS);
        let boundary = |n: u64| count / parts * n + n.min(count % parts);
        boundary(part - 1)..boundary(part)
    }

    fn draws(seed: u64, range: std::ops::Range<u64>) -> impl Iterator<Item = f64> {
        // drawn advances SplitMix exactly once, even for a non-finite pattern.
        let mut state = seed.wrapping_add(range.start.wrapping_mul(SPLITMIX_STEP));
        range.filter_map(move |i| drawn(&mut state, i))
    }

    #[test]
    fn real_text_shards_cover_each_stream_once() {
        for total in [0, 1, 2, 3, 13, 10_001] {
            let mut indices = Vec::new();
            for t in 0..THREADS {
                let ranges = (1..=7).map(|part| worker_range(total, t, part, 7));
                let actual: Vec<_> = ranges.clone().flat_map(|range| draws(7, range)).collect();
                let mut state = 7;
                let expected: Vec<_> = (t..total)
                    .step_by(THREADS as usize)
                    .enumerate()
                    .filter_map(|(i, _)| drawn(&mut state, i as u64))
                    .collect();
                assert_eq!(actual, expected);
                indices.extend(ranges.flatten().map(|i| i * THREADS + t));
            }
            indices.sort_unstable();
            assert!(indices.into_iter().eq(0..total));
        }
        let last = worker_range(PATTERNS, 0, 7, 7).last().unwrap();
        assert_eq!(last * THREADS, u64::from(u32::MAX));
    }

    /// Boundary values, random draws and every finite single-precision real.
    #[test]
    #[ignore = "long: run under SQLite 3.54.1 with make test-sqlite-reals"]
    fn every_real_is_written_as_the_sqlite_linked_writes_it() {
        assert!(
            Linked::new().alike(),
            "the SQLite linked writes reals otherwise; run under SQLite 3.54.1"
        );
        let cases: u64 =
            std::env::var("FONGO_REAL_TEXT_CASES").map_or(400_000_000, |v| v.parse().unwrap());
        let shard = std::env::var("FONGO_REAL_TEXT_SHARD").unwrap_or_else(|_| "1/1".into());
        let (part, parts) = shard
            .split_once('/')
            .expect("FONGO_REAL_TEXT_SHARD must be i/n");
        let (part, parts) = (part.parse::<u64>().unwrap(), parts.parse::<u64>().unwrap());
        assert!(
            (1..=parts).contains(&part) && parts <= PATTERNS / THREADS,
            "invalid FONGO_REAL_TEXT_SHARD {shard}"
        );
        eprintln!(
            "Checking SQLite real text, shard {shard} of {cases} draws and {PATTERNS} f32 patterns"
        );
        let same = |linked: &mut Linked, r: f64| {
            let ours = format!("[{}]", real(r));
            let theirs = linked.json(&[Value::Real(r)]);
            assert_eq!(ours, theirs, "{:#018x}", r.to_bits());
        };
        let mut linked = Linked::new();
        for r in edges() {
            same(&mut linked, r);
        }
        std::thread::scope(|s| {
            for t in 0..THREADS {
                s.spawn(move || {
                    let mut linked = Linked::new();
                    let seed = 20261210 ^ t.wrapping_mul(0xD1B5_4A32_D192_ED03);
                    for r in draws(seed, worker_range(cases, t, part, parts)) {
                        same(&mut linked, r);
                    }
                    for i in worker_range(PATTERNS, t, part, parts) {
                        let bits = (i * THREADS + t) as u32;
                        let r = f64::from(f32::from_bits(bits));
                        if r.is_finite() {
                            same(&mut linked, r);
                        }
                    }
                });
            }
        });
    }
}
