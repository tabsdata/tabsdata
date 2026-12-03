//
// Copyright 2025 Tabsdata Inc.
//

use polars::prelude::*;
use pyo3_polars::derive::polars_expr;
use rand::SeedableRng;
use rand::rngs::{StdRng, SysRng};
use serde::Deserialize;
use std::time::{SystemTime, UNIX_EPOCH};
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
        let timestamp = unix_ts_ms()?;
        let mut generator = V7Generator::with_rand010(rng);
        let mut buffer = [0u8; ID_LENGTH];
        for _ in 0..rows {
            encode_id(
                generator.generate_or_reset_with_ts(timestamp).as_bytes(),
                &mut buffer,
            );
            column.append_value(std::str::from_utf8(&buffer).expect("base32hex is ASCII"));
        }
    }

    Ok(column.finish().into_series())
}

fn unix_ts_ms() -> PolarsResult<u64> {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|elapsed| elapsed.as_millis() as u64)
        .map_err(|error| {
            PolarsError::ComputeError(
                format!("Failed to read the clock for the identifier generator: {error}").into(),
            )
        })
}

#[inline]
fn encode_id(bytes: &[u8; 16], out: &mut [u8; ID_LENGTH]) {
    let value = u128::from_be_bytes(*bytes);
    for (index, slot) in out.iter_mut().take(ID_LENGTH - 1).enumerate() {
        *slot = BASE32HEX_ALPHABET[((value >> (123 - 5 * index)) & 0x1f) as usize];
    }
    out[ID_LENGTH - 1] = BASE32HEX_ALPHABET[((value & 0x07) << 2) as usize];
}

const ID_LENGTH: usize = 26;

const BASE32HEX_ALPHABET: &[u8; 32] = b"0123456789ABCDEFGHIJKLMNOPQRSTUV";

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tableframe::expressions::dtypes::{every_dtype_series, through_plugin};
    use data_encoding::BASE32HEX_NOPAD;
    use rand::RngExt;

    #[test]
    fn test_encode_id_matches_base32hex_nopad() {
        let mut inputs = vec![[0u8; 16], [0xff; 16]];
        for bit in 0..128 {
            inputs.push((1u128 << bit).to_be_bytes());
            inputs.push((!(1u128 << bit)).to_be_bytes());
        }
        let mut rng = StdRng::try_from_rng(&mut SysRng).unwrap();
        inputs.extend((0..100_000).map(|_| rng.random::<[u8; 16]>()));

        let mut expected = [0u8; ID_LENGTH];
        let mut actual = [0u8; ID_LENGTH];
        for bytes in inputs {
            BASE32HEX_NOPAD.encode_mut(&bytes, &mut expected);
            encode_id(&bytes, &mut actual);
            assert_eq!(actual, expected, "{bytes:?}");
        }
    }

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
            handles
                .into_iter()
                .map(|handle| handle.join().unwrap())
                .collect()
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
