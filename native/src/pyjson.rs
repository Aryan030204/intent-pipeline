//! JSON in exactly the form CPython's `json` module produces and accepts.
//!
//! * `dumps(obj)` = `json.dumps(obj, default=str)` with the default arguments (ensure_ascii, ", " and ": "
//!   separators, NaN/Infinity allowed). Returns `None` for anything it does not reproduce byte for byte (a dict key
//!   that is not a str, a subclass of a container, a str holding a lone surrogate...): the caller then uses Python.
//! * `to_py(value)` = what `json.loads` returns for a parsed document (int vs float decided from the number's text,
//!   insertion order kept, the last of duplicate keys wins at the first key's position).

use pyo3::prelude::*;
use pyo3::types::{PyBool, PyDict, PyFloat, PyInt, PyList, PyString, PyTuple};
use serde_json::Value;

/// How `json.dumps` spells a float: `float.__repr__` for finite values (asked of Python itself: when two shortest
/// digit strings round-trip, CPython picks the one nearest the exact value, and Rust's formatter does not always pick
/// the same one), and the json module's own words for the non-finite values.
fn push_float(out: &mut String, f: &Bound<'_, PyFloat>) -> PyResult<()> {
    let v = f.value();
    if v.is_nan() {
        out.push_str("NaN");
    } else if v.is_infinite() {
        out.push_str(if v > 0.0 { "Infinity" } else { "-Infinity" });
    } else {
        out.push_str(f.repr()?.to_str()?);
    }
    Ok(())
}

/// A JSON string literal with ensure_ascii=True escaping (lower-case hex, surrogate pairs above the BMP).
pub fn push_str_literal(out: &mut String, s: &str) {
    out.push('"');
    for c in s.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            '\u{08}' => out.push_str("\\b"),
            '\u{0c}' => out.push_str("\\f"),
            ' '..='~' => out.push(c),
            _ => {
                let mut units = [0u16; 2];
                for unit in c.encode_utf16(&mut units) {
                    out.push_str(&format!("\\u{:04x}", unit));
                }
            }
        }
    }
    out.push('"');
}

/// Appends `json.dumps(obj, default=str)` of `obj`. Ok(false) means "not reproducible here, use Python".
pub fn dump_into(out: &mut String, obj: &Bound<'_, PyAny>, depth: usize) -> PyResult<bool> {
    if depth > 200 {
        return Ok(false); // Python's recursion handling is not reproduced
    }
    if obj.is_none() {
        out.push_str("null");
    } else if let Ok(b) = obj.downcast_exact::<PyBool>() {
        out.push_str(if b.is_true() { "true" } else { "false" });
    } else if let Ok(s) = obj.downcast_exact::<PyString>() {
        match s.to_str() {
            Ok(text) => push_str_literal(out, text),
            Err(_) => return Ok(false), // a lone surrogate
        }
    } else if obj.is_exact_instance_of::<PyInt>() {
        match obj.extract::<i64>() {
            Ok(i) => out.push_str(&i.to_string()),
            Err(_) => out.push_str(obj.str()?.to_str()?), // int.__repr__ == str for an exact int
        }
    } else if let Ok(f) = obj.downcast_exact::<PyFloat>() {
        push_float(out, f)?;
    } else if let Ok(d) = obj.downcast_exact::<PyDict>() {
        if d.is_empty() {
            out.push_str("{}");
            return Ok(true);
        }
        out.push('{');
        let mut first = true;
        for (k, v) in d.iter() {
            if !first {
                out.push_str(", ");
            }
            first = false;
            match k.downcast_exact::<PyString>() {
                Ok(ks) => match ks.to_str() {
                    Ok(text) => push_str_literal(out, text),
                    Err(_) => return Ok(false),
                },
                Err(_) => return Ok(false), // int/float/bool/None keys are converted by Python: leave it to Python
            }
            out.push_str(": ");
            if !dump_into(out, &v, depth + 1)? {
                return Ok(false);
            }
        }
        out.push('}');
    } else if obj.is_exact_instance_of::<PyList>() || obj.is_exact_instance_of::<PyTuple>() {
        let len = obj.len()?;
        if len == 0 {
            out.push_str("[]");
            return Ok(true);
        }
        out.push('[');
        for (i, item) in obj.try_iter()?.enumerate() {
            if i > 0 {
                out.push_str(", ");
            }
            if !dump_into(out, &item?, depth + 1)? {
                return Ok(false);
            }
        }
        out.push(']');
    } else {
        return Ok(false); // default=str and subclasses: Python
    }
    Ok(true)
}

/// `json.dumps(obj, default=str)`, or None when Python must do it.
pub fn dumps(obj: &Bound<'_, PyAny>) -> PyResult<Option<String>> {
    let mut out = String::with_capacity(256);
    Ok(if dump_into(&mut out, obj, 0)? { Some(out) } else { None })
}

/// The Python object `json.loads` would build for `value`. Ok(None): not reproducible (never happens for valid JSON
/// today; kept so a future case falls back instead of diverging).
pub fn to_py<'py>(py: Python<'py>, value: &Value) -> PyResult<Option<Bound<'py, PyAny>>> {
    Ok(Some(match value {
        Value::Null => py.None().into_bound(py),
        Value::Bool(b) => PyBool::new(py, *b).to_owned().into_any(),
        Value::String(s) => PyString::new(py, s).into_any(),
        Value::Number(n) => {
            // arbitrary_precision keeps the literal's text: json.loads makes a float of anything with a fraction or an
            // exponent, and an int (of any size) of the rest.
            let text = n.to_string();
            if text.contains(['.', 'e', 'E']) {
                match text.parse::<f64>() {
                    Ok(f) => PyFloat::new(py, f).into_any(),
                    Err(_) => return Ok(None),
                }
            } else if let Ok(i) = text.parse::<i64>() {
                i.into_pyobject(py)?.into_any()
            } else {
                match py.get_type::<PyInt>().call1((text.as_str(),)) {
                    Ok(big) => big,
                    Err(_) => return Ok(None),
                }
            }
        }
        Value::Array(items) => {
            let list = PyList::empty(py);
            for item in items {
                match to_py(py, item)? {
                    Some(obj) => list.append(obj)?,
                    None => return Ok(None),
                }
            }
            list.into_any()
        }
        Value::Object(map) => {
            let dict = PyDict::new(py);
            for (k, v) in map {
                match to_py(py, v)? {
                    Some(obj) => dict.set_item(k, obj)?,
                    None => return Ok(None),
                }
            }
            dict.into_any()
        }
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn string_escapes_match_python() {
        let mut s = String::new();
        push_str_literal(&mut s, "a\"b\\c\n\u{7f}é😀\u{1}");
        assert_eq!(s, "\"a\\\"b\\\\c\\n\\u007f\\u00e9\\ud83d\\ude00\\u0001\"");
    }
}
