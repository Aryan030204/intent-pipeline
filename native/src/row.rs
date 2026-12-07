//! `pipeline.intent_kafka_writer._event_row(message, session_id, actor_id)`, fast path: the behavioral_events /
//! click_events row of one message, built exactly as message.to_doc() + _extract_*_event_row() build it.
//! Returns None whenever Python must do it (an unusual value somewhere); the result is then identical by construction.

use pyo3::exceptions::{PyTypeError, PyValueError};
use pyo3::intern;
use pyo3::prelude::*;
use pyo3::sync::GILOnceCell;
use pyo3::types::{PyBool, PyDateTime, PyDict, PyFloat, PyInt, PyString, PyTuple};

use crate::pyjson::{dump_into, dumps, push_str_literal};
use crate::pystr::py_strip;
use crate::utm;

const RAW_FIELDS: [&str; 9] = [
    "product_id",
    "variant_id",
    "product_title",
    "variant_title",
    "quantity",
    "price",
    "currency",
    "checkout_total",
    "scroll_percent",
];
const RAW_NUMERIC: [&str; 4] = ["quantity", "price", "checkout_total", "scroll_percent"];
const CLICK_FIELDS: [&str; 8] = ["x", "y", "tag_name", "element_id", "element_name", "element_type", "element_value", "href"];
const SIGNAL_FIELDS: [&str; 4] = ["url_changed", "cart_changed", "ui_changed", "meaningful_scroll"];

static BUILTIN_INT: GILOnceCell<PyObject> = GILOnceCell::new();
static BUILTIN_FLOAT: GILOnceCell<PyObject> = GILOnceCell::new();

fn none(py: Python<'_>) -> Bound<'_, PyAny> {
    py.None().into_bound(py)
}

/// `(str(v).strip() or None) if v is not None else None`. Err(None-marker) is signalled by Ok(None) from the caller.
fn stripped_or_none<'py>(py: Python<'py>, v: &Bound<'py, PyAny>) -> PyResult<Option<Bound<'py, PyAny>>> {
    if v.is_none() {
        return Ok(Some(none(py)));
    }
    let s = v.str()?;
    let Ok(text) = s.to_str() else { return Ok(None) };
    let t = py_strip(text);
    Ok(Some(if t.is_empty() {
        none(py)
    } else if t.len() == text.len() {
        s.into_any()
    } else {
        PyString::new(py, t).into_any()
    }))
}

/// `_coerce_numeric`: float(value), None on TypeError/ValueError (other errors propagate, as in Python).
fn coerce_numeric<'py>(py: Python<'py>, v: Option<Bound<'py, PyAny>>) -> PyResult<Bound<'py, PyAny>> {
    let Some(v) = v else { return Ok(none(py)) };
    if v.is_none() {
        return Ok(none(py));
    }
    if v.is_exact_instance_of::<PyFloat>() {
        return Ok(v);
    }
    let float = BUILTIN_FLOAT.get_or_try_init(py, || Ok::<_, PyErr>(py.get_type::<PyFloat>().into_any().unbind()))?;
    match float.bind(py).call1((v,)) {
        Ok(f) => Ok(f),
        Err(e) if e.is_instance_of::<PyTypeError>(py) || e.is_instance_of::<PyValueError>(py) => Ok(none(py)),
        Err(e) => Err(e),
    }
}

/// `_coerce_int`: int(value), None on TypeError/ValueError.
fn coerce_int<'py>(py: Python<'py>, v: Option<Bound<'py, PyAny>>) -> PyResult<Bound<'py, PyAny>> {
    let Some(v) = v else { return Ok(none(py)) };
    if v.is_none() {
        return Ok(none(py));
    }
    if v.is_exact_instance_of::<PyInt>() {
        return Ok(v);
    }
    let int = BUILTIN_INT.get_or_try_init(py, || Ok::<_, PyErr>(py.get_type::<PyInt>().into_any().unbind()))?;
    match int.bind(py).call1((v,)) {
        Ok(i) => Ok(i),
        Err(e) if e.is_instance_of::<PyTypeError>(py) || e.is_instance_of::<PyValueError>(py) => Ok(none(py)),
        Err(e) => Err(e),
    }
}

/// `doc.get(k) or None`
fn or_none<'py>(py: Python<'py>, v: Bound<'py, PyAny>) -> PyResult<Bound<'py, PyAny>> {
    Ok(if v.is_truthy()? { v } else { none(py) })
}

/// `x or {}` then "not a dict -> {}": the dict to read fields from (None = treat as empty).
fn dict_or_empty<'py>(v: Bound<'py, PyAny>) -> PyResult<Option<Bound<'py, PyDict>>> {
    if !v.is_truthy()? {
        return Ok(None);
    }
    Ok(v.downcast_into::<PyDict>().ok())
}

fn get<'py>(d: &Option<Bound<'py, PyDict>>, key: &str) -> PyResult<Option<Bound<'py, PyAny>>> {
    match d {
        Some(d) => d.get_item(key),
        None => Ok(None),
    }
}

fn utm_tail<'py>(py: Python<'py>, url: &Bound<'py, PyAny>, out: &mut Vec<Bound<'py, PyAny>>) -> PyResult<bool> {
    let values: utm::Utm = match url.downcast_exact::<PyString>() {
        Ok(s) => match s.to_str().ok().and_then(utm::extract) {
            Some(v) => v,
            None => return Ok(false),
        },
        Err(_) if url.is_none() => Default::default(),
        Err(_) => return Ok(false),
    };
    for v in values {
        out.push(match v {
            Some(s) => PyString::new(py, &s).into_any(),
            None => none(py),
        });
    }
    Ok(true)
}

macro_rules! some_or_defer {
    ($e:expr) => {
        match $e {
            Some(v) => v,
            None => return Ok(None),
        }
    };
}

/// ("event" | "click", row) or None.
#[pyfunction]
pub fn event_row<'py>(
    py: Python<'py>,
    message: &Bound<'py, PyAny>,
    session_id: &Bound<'py, PyAny>,
    actor_id: &Bound<'py, PyAny>,
) -> PyResult<Option<(&'static str, Bound<'py, PyTuple>)>> {
    // ---- _extract_common_event_fields(message.to_doc(session_id, actor_id)) ----
    let event_id_obj = message.getattr(intern!(py, "event_id"))?;
    let event_id = if event_id_obj.is_truthy()? { event_id_obj } else { PyString::new(py, "").into_any() };
    let event_id = event_id.str()?;
    let Ok(event_id_text) = event_id.to_str() else { return Ok(None) };
    let event_id_stripped = py_strip(event_id_text);
    let occurred_at = message.getattr(intern!(py, "occurred_at"))?;
    if event_id_stripped.is_empty() || !occurred_at.is_instance_of::<PyDateTime>() {
        return Ok(None); // the extractor rejects it: Python raises the InvalidMessage
    }
    let event_name = message.getattr(intern!(py, "event_name"))?;
    let event_name = if event_name.is_truthy()? { event_name } else { PyString::new(py, "").into_any() };

    let mut row: Vec<Bound<'py, PyAny>> = Vec::with_capacity(30);
    row.push(PyString::new(py, event_id_stripped).into_any());
    row.push(some_or_defer!(stripped_or_none(py, &event_name)?));
    row.push(some_or_defer!(stripped_or_none(py, actor_id)?));
    row.push(some_or_defer!(stripped_or_none(py, &message.getattr(intern!(py, "client_id"))?)?));
    row.push(some_or_defer!(stripped_or_none(py, &message.getattr(intern!(py, "visitor_id"))?)?));
    row.push(some_or_defer!(stripped_or_none(py, session_id)?));
    let url = or_none(py, message.getattr(intern!(py, "url"))?)?;
    row.push(url.clone());
    row.push(or_none(py, message.getattr(intern!(py, "referrer"))?)?);
    row.push(or_none(py, message.getattr(intern!(py, "user_agent"))?)?);

    let msg_type = message.getattr(intern!(py, "type"))?;
    let is_click = msg_type.downcast::<PyString>().map(|s| s.to_str().map(|t| t == "click").unwrap_or(false)).unwrap_or(false);

    if !is_click {
        // ---- _extract_behavioral_event_row ----
        let raw_obj = message.getattr(intern!(py, "raw"))?;
        let raw = dict_or_empty(raw_obj.clone())?;
        if raw_obj.is_truthy()? && raw.is_none() {
            return Ok(None); // a non-dict raw: Python replaces it with {}; not seen in practice
        }
        for field in RAW_FIELDS {
            let source = if field == "scroll_percent" { "percent" } else { field };
            let value = get(&raw, source)?;
            if RAW_NUMERIC.contains(&field) {
                row.push(coerce_numeric(py, value)?);
            } else {
                row.push(match value {
                    Some(v) if !v.is_none() => {
                        if v.is_exact_instance_of::<PyString>() {
                            v
                        } else {
                            v.str()?.into_any()
                        }
                    }
                    _ => none(py),
                });
            }
        }
        let payload = match &raw {
            Some(d) => some_or_defer!(dumps(d.as_any())?),
            None => "{}".to_string(),
        };
        row.push(PyString::new(py, &payload).into_any());
        row.push(occurred_at);
        if !utm_tail(py, &url, &mut row)? {
            return Ok(None);
        }
        return Ok(Some(("event", PyTuple::new(py, row)?)));
    }

    // ---- _extract_click_event_row ----
    let click = dict_or_empty(message.getattr(intern!(py, "click"))?)?;
    let signals = dict_or_empty(message.getattr(intern!(py, "signals"))?)?;
    let bucket = message.getattr(intern!(py, "click_bucket"))?;
    let bucket = if bucket.is_none() {
        bucket
    } else if let Ok(b) = bucket.downcast_exact::<PyString>() {
        match b.to_str() {
            Ok("useful_click") | Ok("dead_click") => bucket,
            _ => none(py),
        }
    } else {
        return Ok(None);
    };

    row.push(coerce_int(py, get(&click, "x")?)?);
    row.push(coerce_int(py, get(&click, "y")?)?);
    for field in ["tag_name", "element_id", "element_name", "element_type"] {
        row.push(match get(&click, field)? {
            Some(v) => some_or_defer!(stripped_or_none(py, &v)?),
            None => none(py),
        });
    }
    for field in ["element_value", "href"] {
        row.push(get(&click, field)?.unwrap_or_else(|| none(py)));
    }
    for field in SIGNAL_FIELDS {
        row.push(match get(&signals, field)? {
            Some(v) if !v.is_none() => PyBool::new(py, v.is_truthy()?).to_owned().into_any(),
            _ => none(py),
        });
    }
    row.push(bucket);

    // json.dumps({"click": {f: click.get(f)}, "signals": {f: signals.get(f)}}, default=str)
    let mut payload = String::with_capacity(256);
    payload.push_str("{\"click\": {");
    for (i, field) in CLICK_FIELDS.iter().enumerate() {
        if i > 0 {
            payload.push_str(", ");
        }
        push_str_literal(&mut payload, field);
        payload.push_str(": ");
        let v = get(&click, field)?.unwrap_or_else(|| none(py));
        if !dump_into(&mut payload, &v, 1)? {
            return Ok(None);
        }
    }
    payload.push_str("}, \"signals\": {");
    for (i, field) in SIGNAL_FIELDS.iter().enumerate() {
        if i > 0 {
            payload.push_str(", ");
        }
        push_str_literal(&mut payload, field);
        payload.push_str(": ");
        let v = get(&signals, field)?.unwrap_or_else(|| none(py));
        if !dump_into(&mut payload, &v, 1)? {
            return Ok(None);
        }
    }
    payload.push_str("}}");
    row.push(PyString::new(py, &payload).into_any());
    row.push(occurred_at);
    if !utm_tail(py, &url, &mut row)? {
        return Ok(None);
    }
    Ok(Some(("click", PyTuple::new(py, row)?)))
}
