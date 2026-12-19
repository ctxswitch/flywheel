use super::reference::{Reference, ReferenceKey};

#[test]
fn public_references_are_url_safe_and_bounded() {
    assert_eq!(
        Reference::parse("some-key_1.2~x").unwrap().as_str(),
        "some-key_1.2~x"
    );
    assert!(Reference::parse("").is_err());
    assert!(Reference::parse("has/a/slash").is_err());
    assert!(Reference::parse("build:http:key").is_err());
    assert!(Reference::parse("proxy:go:abc").is_err());
    assert!(Reference::parse("x".repeat(513)).is_err());
}

#[test]
fn reference_keys_partition_namespaces_with_canonical_wire_prefixes() {
    let user = ReferenceKey::User(Reference::parse("latest").unwrap());
    let http = ReferenceKey::BuildHttp("latest".to_owned());
    let bazel = ReferenceKey::BuildBazelAc("latest".to_owned());
    let proxy = ReferenceKey::Proxy {
        protocol: "go",
        digest: "latest".to_owned(),
    };

    assert_eq!(user.encode(), "latest");
    assert_eq!(http.encode(), "build:http:latest");
    assert_eq!(bazel.encode(), "build:bazel-ac:latest");
    assert_eq!(proxy.encode(), "proxy:go:latest");
    assert_ne!(user.encode(), http.encode());
    assert_ne!(http.encode(), bazel.encode());
    assert_ne!(bazel.encode(), proxy.encode());
}
