use super::reference::Reference;

#[test]
fn public_references_are_url_safe_and_bounded() {
    assert_eq!(
        Reference::parse("some-key_1.2~x").unwrap().as_str(),
        "some-key_1.2~x"
    );
    assert!(Reference::parse("").is_err());
    assert!(Reference::parse("has/a/slash").is_err());
    assert!(Reference::parse("x".repeat(513)).is_err());
}
