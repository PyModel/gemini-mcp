#![cfg(test)]
//! Property tests for the JavaScript built-ins shim (`src/js.rs`), shared byte for byte with
//! `prompt-tool-schema-rs`.

use openai_usage_rs::js::{math_round, number_to_string};
use proptest::prelude::*;

#[test]
fn shim_copies_stay_identical() {
    assert_eq!(
        include_str!("../src/js.rs"),
        include_str!("../../prompt-tool-schema-rs/src/js.rs"),
        "edit openai-usage-rs/src/js.rs, then copy it over prompt-tool-schema-rs/src/js.rs"
    );
}

proptest! {
    #[test]
    fn number_to_string_reads_back_as_the_same_number(x in any::<f64>().prop_filter("finite", |x| x.is_finite())) {
        let text = number_to_string(x);
        let back: f64 = text.parse().unwrap();
        // JavaScript prints -0 as "0", so only the zero sign may change.
        let expected = if x == 0.0 { 0.0f64 } else { x };
        prop_assert_eq!(back.to_bits(), expected.to_bits(), "{} printed as {}", x, text);
    }

    #[test]
    fn math_round_is_an_integer_within_half(x in -1e15f64..1e15) {
        let r = math_round(x);
        prop_assert!(r.fract() == 0.0, "{} rounded to {}", x, r);
        prop_assert!(x - 0.5 < r && r <= x + 0.5, "{} rounded to {}", x, r);
    }
}
