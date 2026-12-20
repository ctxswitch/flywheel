#![no_main]

use arbitrary::Arbitrary;
use flywheel::testing::{
    python_split_encoded_file, rewrite_npm_metadata, rewrite_python_html, rewrite_python_json,
};
use libfuzzer_sys::fuzz_target;

#[derive(Arbitrary, Debug)]
struct Input {
    is_project_page: bool,
    payload: Vec<u8>,
    encoded_file: String,
}

fuzz_target!(|input: Input| {
    let py_allowed = ["https://pypi.org", "https://files.pythonhosted.org"];
    let npm_allowed = ["https://registry.npmjs.org"];

    let _ = rewrite_python_html(
        "https://pypi.org/simple/pkg/",
        input.is_project_page,
        &input.payload,
        &py_allowed,
        "http://flywheel.local",
    );
    let _ = rewrite_python_json(
        "https://pypi.org/simple/pkg/",
        input.is_project_page,
        &input.payload,
        &py_allowed,
        "http://flywheel.local",
    );
    let _ = rewrite_npm_metadata(
        "https://registry.npmjs.org/pkg",
        &input.payload,
        &npm_allowed,
        "http://flywheel.local",
    );

    let (base, suffix) = python_split_encoded_file(&input.encoded_file);
    assert_eq!(base.len() + suffix.len(), input.encoded_file.len());
});
