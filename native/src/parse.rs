//! `pipeline.intent_kafka_contract.parse_record`, fast path.
//!
//! Decodes and validates one Kafka record value. On success returns the fields the Python side turns into an
//! IntentMessage. Returns None for ANY record that is invalid or merely unusual (a format it does not parse itself):
//! the caller then runs the Python parser, which raises the exact InvalidMessage the contract defines, or accepts a
//! form this fast path does not know. So the fast path can only ever agree with Python or defer to it.

use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyByteArray, PyDateTime, PyTuple};
use serde_json::{Map, Value};

use crate::pyjson::to_py;
use crate::pystr::{py_len, py_strip};

const MAX_ID_LENGTH: usize = 100;
const ATC_EVENT_NAME: &str = "product_added_to_cart";

/// Naive datetime parts of "YYYY-MM-DDTHH:MM:SS[.fff|.ffffff]", the form /track sends (after the trailing Z is
/// removed). Anything else: None (Python's fromisoformat decides).
fn parse_wall_clock(s: &str) -> Option<(i32, u8, u8, u8, u8, u8, u32)> {
    let b = s.as_bytes();
    if !(b.len() == 19 || b.len() == 23 || b.len() == 26) {
        return None;
    }
    let digits = |r: std::ops::Range<usize>| -> Option<u32> {
        let mut v = 0u32;
        for &c in &b[r] {
            if !c.is_ascii_digit() {
                return None;
            }
            v = v * 10 + (c - b'0') as u32;
        }
        Some(v)
    };
    if b[4] != b'-' || b[7] != b'-' || b[10] != b'T' || b[13] != b':' || b[16] != b':' {
        return None;
    }
    let (year, month, day) = (digits(0..4)?, digits(5..7)?, digits(8..10)?);
    let (hour, minute, second) = (digits(11..13)?, digits(14..16)?, digits(17..19)?);
    let micro = match b.len() {
        19 => 0,
        _ if b[19] != b'.' => return None,
        23 => digits(20..23)? * 1000,
        _ => digits(20..26)?,
    };
    let leap = (year % 4 == 0 && year % 100 != 0) || year % 400 == 0;
    let days = match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 if leap => 29,
        2 => 28,
        _ => return None,
    };
    if year < 1 || day < 1 || day > days || hour > 23 || minute > 59 || second > 59 {
        return None;
    }
    Some((year as i32, month as u8, day as u8, hour as u8, minute as u8, second as u8, micro))
}

fn datetime<'py>(py: Python<'py>, s: &str) -> PyResult<Option<Bound<'py, PyAny>>> {
    let Some((y, mo, d, h, mi, se, us)) = parse_wall_clock(s) else { return Ok(None) };
    Ok(Some(PyDateTime::new(py, y, mo, d, h, mi, se, us, None)?.into_any()))
}

/// The three-way outcome of reading a field: a value, "absent" (Python's None), or "let Python decide".
enum Field<T> {
    Value(T),
    Absent,
    Defer,
}

/// `_text(payload, field, required=..., id_field=...)`
fn text<'a>(obj: &'a Map<String, Value>, field: &str, required: bool, id_field: bool) -> Field<&'a str> {
    match obj.get(field) {
        None | Some(Value::Null) => {
            if required {
                Field::Defer
            } else {
                Field::Absent
            }
        }
        Some(Value::String(s)) => {
            if py_strip(s).is_empty() {
                return if required { Field::Defer } else { Field::Absent };
            }
            if id_field && py_len(s) > MAX_ID_LENGTH {
                return Field::Defer;
            }
            Field::Value(s.as_str())
        }
        Some(_) => Field::Defer,
    }
}

/// `_optional_time`: a str ending in Z that parses, else None. A Z-terminated string this parser cannot read defers.
fn optional_time<'py>(py: Python<'py>, value: Option<&Value>) -> PyResult<Field<Bound<'py, PyAny>>> {
    match value {
        Some(Value::String(s)) if s.ends_with('Z') => match datetime(py, &s[..s.len() - 1])? {
            Some(dt) => Ok(Field::Value(dt)),
            None => Ok(Field::Defer),
        },
        _ => Ok(Field::Absent),
    }
}

/// `_object(payload, field)`
fn object<'py>(py: Python<'py>, obj: &Map<String, Value>, field: &str) -> PyResult<Field<Bound<'py, PyAny>>> {
    match obj.get(field) {
        None | Some(Value::Null) => Ok(Field::Absent),
        Some(v @ Value::Object(_)) => Ok(match to_py(py, v)? {
            Some(o) => Field::Value(o),
            None => Field::Defer,
        }),
        Some(_) => Ok(Field::Defer),
    }
}

macro_rules! take {
    ($e:expr) => {
        match $e {
            Field::Value(v) => Some(v),
            Field::Absent => None,
            Field::Defer => return Ok(None),
        }
    };
}

fn opt_str<'py>(py: Python<'py>, v: Option<&str>) -> Bound<'py, PyAny> {
    match v {
        Some(s) => pyo3::types::PyString::new(py, s).into_any(),
        None => py.None().into_bound(py),
    }
}

fn opt_obj<'py>(py: Python<'py>, v: Option<Bound<'py, PyAny>>) -> Bound<'py, PyAny> {
    v.unwrap_or_else(|| py.None().into_bound(py))
}

/// (type, brand_id, event_id, event_name, actor_id, client_id, visitor_id, claimed_at, received_at,
///  client_occurred_at, url, referrer, user_agent, raw, click, signals, click_bucket) or None.
#[pyfunction]
pub fn parse_payload<'py>(py: Python<'py>, value: &Bound<'py, PyAny>) -> PyResult<Option<Bound<'py, PyTuple>>> {
    let owned;
    let bytes: &[u8] = if let Ok(b) = value.downcast_exact::<PyBytes>() {
        b.as_bytes()
    } else if let Ok(b) = value.downcast_exact::<PyByteArray>() {
        owned = b.to_vec();
        &owned
    } else {
        return Ok(None);
    };
    let Ok(document) = std::str::from_utf8(bytes) else { return Ok(None) };
    let Ok(Value::Object(obj)) = serde_json::from_str::<Value>(document) else { return Ok(None) };

    // schema_version must be 1 (an exact integer literal here; 1.0 and friends are Python's call)
    match obj.get("schema_version") {
        Some(Value::Number(n)) if n.to_string() == "1" => {}
        _ => return Ok(None),
    }
    let msg_type = match obj.get("type") {
        Some(Value::String(t)) if t == "event" || t == "click" => t.as_str(),
        _ => return Ok(None),
    };
    let brand_id = take!(text(&obj, "brand_id", true, true));
    let event_id = take!(text(&obj, "event_id", true, true));
    let event_name = take!(text(&obj, "event_name", true, true)).unwrap_or_default();
    if (msg_type == "click") != (event_name == "click") {
        return Ok(None);
    }

    let received_at = take!(optional_time(py, obj.get("received_at"))?);
    let claimed_at = match obj.get("occurred_at") {
        Some(Value::String(s)) if s.ends_with('Z') => match datetime(py, &s[..s.len() - 1])? {
            Some(dt) => dt,
            None => return Ok(None),
        },
        _ => return Ok(None),
    };
    let client_occurred_at = take!(optional_time(py, obj.get("client_occurred_at"))?);

    let actor_id = take!(text(&obj, "actor_id", false, true));
    let client_id = take!(text(&obj, "client_id", false, true));
    let visitor_id = take!(text(&obj, "visitor_id", false, true));
    let url = take!(text(&obj, "url", false, false));
    let referrer = take!(text(&obj, "referrer", false, false));
    let user_agent = take!(text(&obj, "user_agent", false, false));
    let raw = take!(object(py, &obj, "raw")?);
    let click = take!(object(py, &obj, "click")?);
    let signals = take!(object(py, &obj, "signals")?);
    let click_bucket = match obj.get("click_bucket") {
        None | Some(Value::Null) => None,
        Some(v) => match to_py(py, v)? {
            Some(o) => Some(o),
            None => return Ok(None),
        },
    };

    if msg_type == "click" {
        if click.is_none() {
            return Ok(None);
        }
        match obj.get("click_bucket") {
            None | Some(Value::Null) => {}
            Some(Value::String(b)) if b == "useful_click" || b == "dead_click" => {}
            _ => return Ok(None),
        }
    }
    if msg_type == "event" && event_name == ATC_EVENT_NAME {
        let product_ok = match obj.get("raw").and_then(|r| r.get("product_id")) {
            Some(Value::String(p)) => !py_strip(p).is_empty() && py_len(p) <= MAX_ID_LENGTH,
            _ => false,
        };
        if !product_ok {
            return Ok(None);
        }
    }

    let fields: Vec<Bound<'py, PyAny>> = vec![
        opt_str(py, Some(msg_type)),
        opt_str(py, brand_id),
        opt_str(py, event_id),
        opt_str(py, Some(event_name)),
        opt_str(py, actor_id),
        opt_str(py, client_id),
        opt_str(py, visitor_id),
        claimed_at,
        opt_obj(py, received_at),
        opt_obj(py, client_occurred_at),
        opt_str(py, url),
        opt_str(py, referrer),
        opt_str(py, user_agent),
        opt_obj(py, raw),
        opt_obj(py, click),
        opt_obj(py, signals),
        opt_obj(py, click_bucket),
    ];
    Ok(Some(PyTuple::new(py, fields)?))
}

#[cfg(test)]
mod tests {
    use super::parse_wall_clock;

    #[test]
    fn wall_clock() {
        assert_eq!(parse_wall_clock("2026-12-07T10:30:00.123"), Some((2026, 12, 7, 10, 30, 0, 123000)));
        assert_eq!(parse_wall_clock("2024-02-29T00:00:00"), Some((2024, 2, 29, 0, 0, 0, 0)));
        assert_eq!(parse_wall_clock("2025-02-29T00:00:00"), None);
        assert_eq!(parse_wall_clock("2026-12-07 10:30:00"), None);
        assert_eq!(parse_wall_clock("2026-12-07T10:30:00.1234"), None);
    }
}
