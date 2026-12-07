//! intent_native: Rust implementations of the intent Kafka worker's CPU-bound steps.
//!
//! Every function mirrors a Python function of the pipeline and either returns exactly what that function returns
//! or `None`, meaning "run the Python implementation". The Python code stays the reference (see
//! pipeline/native.py and tests/test_native_equivalence.py); this module never decides anything on its own.

use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyList, PyString, PyTuple};

mod parse;
mod pyjson;
mod pystr;
mod row;
mod utm;

/// `pipeline.utm.extract_utm(url)` for a str, or None (use Python).
#[pyfunction]
fn extract_utm<'py>(py: Python<'py>, url: &Bound<'py, PyAny>) -> PyResult<Option<Bound<'py, PyTuple>>> {
    let Ok(s) = url.downcast_exact::<PyString>() else { return Ok(None) };
    let Ok(text) = s.to_str() else { return Ok(None) };
    let Some(values) = utm::extract(text) else { return Ok(None) };
    let items: Vec<Option<String>> = values.into_iter().collect();
    Ok(Some(PyTuple::new(py, items)?))
}

/// `pipeline.intent_kafka_store.bulk_chunks` boundaries: the end index of each chunk of `rows`, where a chunk holds at
/// most `max_rows` rows and closes before its data would pass `max_bytes` (len() of str/bytes values, 8 for others).
#[pyfunction]
fn chunk_ends(rows: &Bound<'_, PyList>, max_rows: usize, max_bytes: usize) -> PyResult<Vec<usize>> {
    let mut ends = Vec::new();
    let (mut count, mut size) = (0usize, 0usize);
    for (index, row) in rows.iter().enumerate() {
        let mut row_size = 0usize;
        for value in row.try_iter()? {
            let value = value?;
            row_size += if value.is_instance_of::<PyString>() || value.is_instance_of::<PyBytes>() {
                value.len()?
            } else {
                8
            };
        }
        if count > 0 && (count >= max_rows || size + row_size > max_bytes) {
            ends.push(index);
            count = 0;
            size = 0;
        }
        count += 1;
        size += row_size;
    }
    if count > 0 {
        ends.push(rows.len());
    }
    Ok(ends)
}

/// `tuple(value for row in rows for value in row)`
#[pyfunction]
fn flatten<'py>(py: Python<'py>, rows: &Bound<'py, PyAny>) -> PyResult<Bound<'py, PyTuple>> {
    let mut out: Vec<Bound<'py, PyAny>> = Vec::with_capacity(rows.len().unwrap_or(0) * 30);
    for row in rows.try_iter()? {
        for value in row?.try_iter()? {
            out.push(value?);
        }
    }
    PyTuple::new(py, out)
}

#[pymodule]
fn intent_native(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_function(wrap_pyfunction!(parse::parse_payload, m)?)?;
    m.add_function(wrap_pyfunction!(row::event_row, m)?)?;
    m.add_function(wrap_pyfunction!(extract_utm, m)?)?;
    m.add_function(wrap_pyfunction!(chunk_ends, m)?)?;
    m.add_function(wrap_pyfunction!(flatten, m)?)?;
    m.add("__version__", env!("CARGO_PKG_VERSION"))?;
    Ok(())
}
