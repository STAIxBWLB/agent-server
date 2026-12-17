//! Exact replay candidates for the decimal parser shipped through 0.7.4.
//! These hashes are only for comparison. New writes always use the current row.

use serde::Serialize;
use serde_json::Number;
use sha2::{Digest, Sha256};

/// Legacy serde_json rounded the integer significand to binary64 *before*
/// scaling it by a rounded power of ten. The exporters emit shortest decimals,
/// so a float's significant digits fit in u64. Preserve integer JSON types.
pub(super) fn legacy_number(number: &mut Number) -> bool {
    if !number.is_f64() {
        return false;
    }
    let text = number.to_string();
    let unsigned = text.trim_start_matches('-');
    let (mantissa, mut exponent) = unsigned
        .split_once('e')
        .map_or((unsigned, 0_i32), |(m, e)| {
            (m, e.parse().expect("finite JSON exponent"))
        });
    if let Some((_, fraction)) = mantissa.split_once('.') {
        exponent -= fraction.len() as i32;
    }
    let digits = mantissa.replace('.', "");
    let mut value = digits.parse::<u64>().expect("shortest decimal significand") as f64;
    if exponent < -308 {
        value /= 1e308;
        exponent += 308;
    }
    // Decimal parsing gives the nearest power, as in the old lookup table.
    let scale = format!("1e{}", exponent.abs()).parse::<f64>().unwrap();
    value = if exponent < 0 {
        value / scale
    } else {
        value * scale
    };
    if text.starts_with('-') {
        value = -value;
    }
    let Some(legacy) = Number::from_f64(value) else {
        return false;
    };
    if legacy == *number {
        return false;
    }
    *number = legacy;
    true
}

/// A direct POST used one parse. A collector followed by the server used
/// two. Advance all fields together, never mix values from different passes.
pub(super) fn legacy_hashes<T: Clone + Serialize>(
    row: &T,
    round: impl Fn(&mut T) -> bool,
) -> Vec<String> {
    let mut candidate = row.clone();
    let mut hashes = Vec::new();
    for _ in 0..2 {
        if !round(&mut candidate) {
            break;
        }
        let bytes = serde_json::to_vec(&candidate).expect("typed rows serialize");
        hashes.push(format!("{:x}", Sha256::digest(bytes)));
    }
    hashes
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn legacy_float_passes_follow_the_old_parser_as_a_whole_row() {
        // serde_json 1.0.154 without float_roundtrip. The first value
        // changes twice, the second stabilizes after one conversion.
        let current = "[1.4493668658778215e-7,-0.09090909090909091,9007199254740993]";
        let values: Vec<Number> = serde_json::from_str(current).unwrap();
        let candidates = legacy_hashes(&values, |values| {
            values
                .iter_mut()
                .fold(false, |changed, n| legacy_number(n) | changed)
        });
        let expected = [
            "[1.4493668658778218e-7,-0.09090909090909093,9007199254740993]",
            "[1.449366865877822e-7,-0.09090909090909093,9007199254740993]",
        ]
        .map(|json| format!("{:x}", Sha256::digest(json.as_bytes())));
        assert_eq!(candidates, expected);
        assert_eq!(serde_json::to_string(&values).unwrap(), current);
    }
}
