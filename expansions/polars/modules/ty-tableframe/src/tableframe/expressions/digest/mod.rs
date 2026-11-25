//
// Copyright 2026 Tabsdata Inc.
//

use data_encoding::HEXLOWER;
use polars::prelude::*;
use pyo3_polars::derive::polars_expr;
use sha2::{Digest, Sha256};

/*
Functions marked as 'polars_expr' cannot be easily tested. To allow having test, we use the pattern
function (polars expr) + function-impl (actual implementation).
 */

#[inline]
#[polars_expr(output_type = String)]
/// SHA-256 digest of every value of a column (String `Series`).
///
/// # Behavior
/// - Expects **exactly one** input `Series` in `batch`, of dtype `pl.String` or `pl.Binary`;
///   returns an error otherwise.
/// - A string is hashed as its UTF-8 bytes, so a string and the binary value holding the same
///   bytes give the same digest.
/// - Returns a `Series` of dtype `pl.String` with the **same length** and name as the input:
///   each digest as 64 lowercase hexadecimal characters, and null for a null input.
///
/// The digest depends only on the bytes of the value: it is the same on every platform, for
/// every Polars version and in every release, so it can be stored and compared across runs.
///
/// # Errors
/// - If `batch.len() != 1`.
/// - If the input is neither a string nor a binary column.
///
pub fn _sha256(batch: &[Series]) -> PolarsResult<Series> {
    _sha256_impl(batch)
}

#[inline]
pub fn _sha256_impl(batch: &[Series]) -> PolarsResult<Series> {
    if batch.len() != 1 {
        return Err(PolarsError::InvalidOperation(
            format!("Expected exactly one input series; got {}", batch.len()).into(),
        ));
    }

    let series = &batch[0];
    let digests: StringChunked = match series.dtype() {
        DataType::String => series
            .str()?
            .iter()
            .map(|value| value.map(|text| sha256(text.as_bytes())))
            .collect(),
        DataType::Binary => series
            .binary()?
            .iter()
            .map(|value| value.map(sha256))
            .collect(),
        dtype => {
            return Err(PolarsError::InvalidOperation(
                format!("sha256 expects a string or binary column; got {dtype}").into(),
            ));
        }
    };

    Ok(digests.with_name(series.name().clone()).into_series())
}

#[inline]
pub fn sha256(bytes: &[u8]) -> String {
    HEXLOWER.encode(&Sha256::digest(bytes))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tableframe::expressions::dtypes::{every_dtype_series, through_plugin};

    const EMPTY: &str = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";
    const ABC: &str = "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad";
    const EURO: &str = "c4cc90ed3d26f12d4b08a75140970a7904035c31cbb4515a83f19b9003c00d1d";
    const BYTES: &str = "06eb7d6a69ee19e5fbdf749018d3d2abfa04bcbd1365db312eb86dc7169389b8";

    #[test]
    fn test_sha256_of_strings() {
        let input = Series::new("text".into(), [Some(""), Some("abc"), None, Some("€")]);
        let result = _sha256_impl(&[input]).expect("Error running the 'sha256' expression");
        let expected = Series::new("text".into(), [Some(EMPTY), Some(ABC), None, Some(EURO)]);
        assert_eq!(result.dtype(), &DataType::String);
        assert!(result.equals_missing(&expected));
        assert_eq!(result.name(), expected.name());
    }

    #[test]
    fn test_sha256_of_binary_values_matches_their_text() {
        let text = Series::new("value".into(), [Some("abc"), None, Some("€")]);
        let bytes = text.cast(&DataType::Binary).unwrap();
        let of_text = _sha256_impl(&[text]).unwrap();
        let of_bytes = _sha256_impl(&[bytes]).unwrap();
        assert!(of_text.equals_missing(&of_bytes));
    }

    #[test]
    fn test_sha256_of_bytes_that_are_not_text() {
        let bytes: [&[u8]; 2] = [&[0x00, 0xff], &[]];
        let input = Series::new("raw".into(), bytes);
        let result = _sha256_impl(&[input]).unwrap();
        let digests = result.str().unwrap();
        assert_eq!(digests.get(0), Some(BYTES));
        assert_eq!(digests.get(1), Some(EMPTY));
    }

    #[test]
    fn test_sha256_of_an_empty_column() {
        let input = Series::new_empty("text".into(), &DataType::String);
        let result = _sha256_impl(&[input]).unwrap();
        assert_eq!(result.len(), 0);
        assert_eq!(result.dtype(), &DataType::String);
    }

    #[test]
    fn test_sha256_takes_one_input() {
        let input = Series::new("text".into(), ["abc"]);
        assert!(_sha256_impl(&[]).is_err());
        assert!(_sha256_impl(&[input.clone(), input]).is_err());
    }

    #[test]
    fn test_sha256_takes_strings_and_binary_values_only() {
        for series in every_dtype_series() {
            let result = _sha256_impl(&[through_plugin(&series)]);
            let hashable = matches!(series.dtype(), DataType::String | DataType::Binary);
            assert_eq!(result.is_ok(), hashable, "{}", series.name());
            if let Ok(digests) = result {
                assert_eq!(digests.len(), series.len(), "{}", series.name());
                assert_eq!(
                    digests.null_count(),
                    series.null_count(),
                    "{}",
                    series.name()
                );
            }
        }
    }
}
