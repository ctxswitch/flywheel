#![no_main]

use arbitrary::Arbitrary;
use flywheel::testing::{
    cargo_crate_download_path, is_valid_reference, parse_artifact_id, parse_reference,
};
use flywheel_common::routes::classify_route;
use flywheel_router::ring::{Ring, RingMember, key_position};
use http::Method;
use libfuzzer_sys::fuzz_target;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};

#[derive(Arbitrary, Debug)]
struct Input {
    path: String,
    algorithm: String,
    digest: String,
    reference: String,
    crate_name: String,
    crate_version: String,
    members: Vec<String>,
}

fuzz_target!(|input: Input| {
    let get = classify_route(&Method::GET, &input.path)
        .map(|id| (id.kind.to_owned(), id.id.into_owned()));
    let put = classify_route(&Method::PUT, &input.path)
        .map(|id| (id.kind.to_owned(), id.id.into_owned()));
    assert_eq!(get, put);

    if let Some((kind, id)) = &get {
        let pos = key_position(kind, id);
        if let Some(pos) = pos {
            let members: Vec<RingMember> = input
                .members
                .iter()
                .take(16)
                .enumerate()
                .map(|(i, id)| RingMember {
                    id: id.clone(),
                    address: SocketAddr::new(
                        IpAddr::V4(Ipv4Addr::new(10, 0, 0, (i % 250 + 1) as u8)),
                        8080,
                    ),
                })
                .collect();
            let ring = Ring::new(members);
            let _ = ring.owner(pos);
        }
    }

    let _ = parse_artifact_id(&input.algorithm, &input.digest);
    assert_eq!(
        is_valid_reference(&input.reference),
        parse_reference(&input.reference).is_ok()
    );

    if let Some(path) = cargo_crate_download_path(&input.crate_name, &input.crate_version) {
        assert!(
            path.split('/')
                .all(|seg| !seg.is_empty() && seg != "." && seg != "..")
        );
        assert!(!path.contains('\\'));
    }
});
