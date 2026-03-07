use pyo3::prelude::*;

use criticalds_core::CriticalDS;

/// Python wrapper around `criticalds::CriticalDS`.
#[pyclass(name = "CriticalDS")]
pub struct PyCriticalDS {
    inner: CriticalDS,
}

/// Convert a CDS timestamp string to a Python `datetime.datetime`.
#[pyfunction]
fn cds_to_datetime(_py: Python<'_>, _cds: &str) -> PyResult<PyObject> {
    unimplemented!("cds_to_datetime is not yet implemented")
}

/// Convert a Python `datetime.datetime` to a CDS timestamp string.
#[pyfunction]
fn datetime_to_cds(_py: Python<'_>, _dt: PyObject) -> PyResult<String> {
    unimplemented!("datetime_to_cds is not yet implemented")
}

/// The `criticalds` Python extension module.
#[pymodule]
fn criticalds(_py: Python<'_>, m: &PyModule) -> PyResult<()> {
    m.add_class::<PyCriticalDS>()?;
    m.add_function(wrap_pyfunction!(cds_to_datetime, m)?)?;
    m.add_function(wrap_pyfunction!(datetime_to_cds, m)?)?;
    Ok(())
}
