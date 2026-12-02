//
// Copyright 2025 Tabsdata Inc.
//

use data_encoding::BASE32HEX_NOPAD;
use polars::prelude::*;
use pyo3_polars::derive::polars_expr;
use rand::SeedableRng;
use rand::rngs::{StdRng, SysRng};
use serde::Deserialize;
use td_common::logging;
use td_common::logging::LoggingOptions;
use tracing::{Level, debug};
use uuid7::V7Generator;

/// Arguments passed to the `_identifier_generator` Polars expression.
///
/// # Fields
/// - `temp_column`: Name of the (temporary) output column that will hold the
///   list/struct with the extracted captures.
/// - `_index`: index of the underlying TableFrame; currently unused but reserved
///   for future use.
///
#[derive(Deserialize, Debug)]
pub struct IdentifierGeneratorKwargs {
    temp_column: String,
    _index: Option<i64>,
}

/*
Functions marked as 'polars_expr' cannot be easily tested. To allow having test, we use the pattern
function (polars expr) + function-impl (actual implementation).
 */

#[inline]
#[polars_expr(output_type = String)]
/// Generate a per-row identifier column (String `Series`).
///
/// This expression produces a system string (String `Series`) identifier for every input row.
///
/// # Behavior
/// - Expects **exactly one** input `Series` in `batch`; returns an error otherwise.
/// - Returns a `Series` of dtype `pl.String` with the **same length** as the input.
/// - Empty input yields an empty output `Series`.
///
/// # Errors
/// - If `batch.len() != 1`.
///
pub fn _identifier_generator(
    batch: &[Series],
    kwargs: IdentifierGeneratorKwargs,
) -> PolarsResult<Series> {
    logging::start_with(LoggingOptions {
        max_level: Some(Level::ERROR),
        ..Default::default()
    });
    debug!(
        "Executing identifier generator expression function with parameters: {:?}",
        kwargs
    );
    _identifier_generator_impl(batch, kwargs)
}

#[inline]
pub fn _identifier_generator_impl(
    batch: &[Series],
    kwargs: IdentifierGeneratorKwargs,
) -> PolarsResult<Series> {
    if batch.len() != 1 {
        return Err(PolarsError::InvalidOperation(
            format!("Expected exactly one input series; got {}", batch.len()).into(),
        ));
    }

    let rows = batch[0].len();

    let mut column = StringChunkedBuilder::new(kwargs.temp_column.into(), rows);
    if rows > 0 {
        let rng = StdRng::try_from_rng(&mut SysRng).map_err(|error| {
            PolarsError::ComputeError(
                format!("Failed to seed the identifier generator: {error}").into(),
            )
        })?;
        let mut generator = V7Generator::with_rand010(rng);
        let mut buffer = [0u8; ID_LENGTH];
        for _ in 0..rows {
            BASE32HEX_NOPAD.encode_mut(generator.generate().as_bytes(), &mut buffer);
            column.append_value(std::str::from_utf8(&buffer).expect("base32hex is ASCII"));
        }
    }

    Ok(column.finish().into_series())
}

const ID_LENGTH: usize = 26;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tableframe::expressions::dtypes::{every_dtype_series, through_plugin};

    #[test]
    fn test_identifier_generator_of_every_dtype() {
        for series in every_dtype_series() {
            let kwargs = IdentifierGeneratorKwargs {
                temp_column: "id".to_string(),
                _index: None,
            };
            let ids = _identifier_generator_impl(&[through_plugin(&series)], kwargs).unwrap();
            assert_eq!(ids.len(), series.len(), "{}", series.name());
            assert_eq!(ids.dtype(), &DataType::String, "{}", series.name());
        }
    }

    #[test]
    fn test_identifier_generator_unique_across_parallel_batches() {
        use std::collections::HashSet;

        let batches = 8;
        let rows = 50_000;
        let ids: Vec<Series> = std::thread::scope(|scope| {
            let handles: Vec<_> = (0..batches)
                .map(|_| {
                    scope.spawn(|| {
                        let input = Series::new("input".into(), vec![0u32; rows]);
                        let kwargs = IdentifierGeneratorKwargs {
                            temp_column: "id".to_string(),
                            _index: None,
                        };
                        _identifier_generator_impl(&[input], kwargs).unwrap()
                    })
                })
                .collect();
            handles.into_iter().map(|handle| handle.join().unwrap()).collect()
        });

        let mut seen = HashSet::with_capacity(batches * rows);
        for batch in &ids {
            assert_eq!(batch.len(), rows);
            for id in batch.str().unwrap().iter().map(Option::unwrap) {
                assert_eq!(id.len(), ID_LENGTH);
                assert!(BASE32HEX_NOPAD.decode(id.as_bytes()).is_ok());
                assert!(seen.insert(id.to_string()), "duplicate id {id}");
            }
        }
    }
}
