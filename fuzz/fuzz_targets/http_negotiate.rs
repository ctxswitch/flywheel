#![no_main]

use arbitrary::Arbitrary;
use flywheel::testing::{
    RangeSelection, accepts_zstd_value, negotiate_npm, negotiate_python, parse_qvalue, parse_range,
};
use libfuzzer_sys::fuzz_target;

#[derive(Arbitrary, Debug)]
struct Input {
    qvalue: String,
    accept_encoding: String,
    range: Option<String>,
    content_len: u64,
    accept: Option<String>,
}

fuzz_target!(|input: Input| {
    if let Some(q) = parse_qvalue(&input.qvalue) {
        assert!(q.is_finite() && (0.0..=1.0).contains(&q));
    }

    let _ = accepts_zstd_value(&input.accept_encoding);

    if let RangeSelection::Partial { start, end } =
        parse_range(input.range.as_deref(), input.content_len)
    {
        assert!(input.content_len > 0);
        assert!(start <= end && end < input.content_len);
    }

    let _ = negotiate_python(input.accept.as_deref());
    let _ = negotiate_npm(input.accept.as_deref());
});
