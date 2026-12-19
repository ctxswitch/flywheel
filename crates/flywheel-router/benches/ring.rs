use criterion::{BenchmarkId, Criterion, criterion_group, criterion_main};
use flywheel_common::{clock::SystemClock, routes::classify_route};
use flywheel_router::{
    discovery::RingState,
    ring::{Ring, RingMember, key_position},
};
use http::Method;
use std::{
    hint::black_box,
    net::{IpAddr, Ipv4Addr, SocketAddr},
    sync::Arc,
};

fn make_members(count: usize) -> Vec<RingMember> {
    (0..count)
        .map(|i| RingMember {
            id: format!("flywheel-{i}.shards.flywheel.svc.cluster.local"),
            address: SocketAddr::new(
                IpAddr::V4(Ipv4Addr::new(10, 0, (i / 256) as u8, (i % 256) as u8)),
                8080,
            ),
        })
        .collect()
}

fn bench_ring_build(c: &mut Criterion) {
    let mut group = c.benchmark_group("ring_build");
    for shards in [3usize, 16, 64] {
        let members = make_members(shards);
        group.bench_with_input(
            BenchmarkId::from_parameter(shards),
            &members,
            |b, members| b.iter(|| Ring::new(black_box(members.clone()))),
        );
    }
    group.finish();
}

fn bench_ring_lookup(c: &mut Criterion) {
    let mut group = c.benchmark_group("ring_owner");
    let positions: Vec<u64> = (0..256)
        .map(|i| key_position("artifact", &format!("{i:064x}")).unwrap())
        .collect();
    for shards in [3usize, 16, 64] {
        let ring = Ring::new(make_members(shards));
        let mut idx = 0usize;
        group.bench_with_input(BenchmarkId::from_parameter(shards), &ring, |b, ring| {
            b.iter(|| {
                let pos = positions[idx & 255];
                idx = idx.wrapping_add(1);
                black_box(ring.owner(black_box(pos)))
            })
        });
    }
    group.finish();
}

fn bench_key_position_and_classify(c: &mut Criterion) {
    let mut group = c.benchmark_group("routing_key");
    let digest = "a3f5c8e1b2d406987123456789abcdef0123456789abcdef0123456789abcdef";
    group.bench_function("key_position_artifact", |b| {
        b.iter(|| key_position(black_box("artifact"), black_box(digest)))
    });

    let routes = [
        (
            Method::GET,
            "/artifacts/sha256/a3f5c8e1b2d406987123456789abcdef0123456789abcdef0123456789abcdef",
        ),
        (
            Method::PUT,
            "/build-cache/http/go-action-0123456789abcdef0123456789abcdef",
        ),
        (
            Method::GET,
            "/build-cache/bazel/cas/a3f5c8e1b2d406987123456789abcdef0123456789abcdef0123456789abcdef",
        ),
        (Method::GET, "/references/toolchain-linux-amd64"),
        (Method::GET, "/proxy/python/simple/requests/"),
        (
            Method::GET,
            "/proxy/npm/-/tarball/aHR0cHM6Ly9yZWdpc3RyeS5ucG1qcy5vcmcvcmVhY3QvLS9yZWFjdC0xOC4yLjAudGd6",
        ),
        (Method::GET, "/proxy/cargo/crates/serde/1.0.228/download"),
    ];
    let mut idx = 0usize;
    group.bench_function("classify_route_mixed", |b| {
        b.iter(|| {
            let (method, path) = &routes[idx % routes.len()];
            idx = idx.wrapping_add(1);
            black_box(classify_route(black_box(method), black_box(path)))
        })
    });
    group.finish();
}

fn bench_ring_state_read(c: &mut Criterion) {
    let mut group = c.benchmark_group("ring_state_read");
    let state = RingState::new(Arc::new(SystemClock), 2, 300);
    state.apply_snapshot(make_members(16));
    group.bench_function("healthy_16_shards", |b| b.iter(|| black_box(state.ring())));

    // Eject one member with a future retry deadline to benchmark the fast-path deadline check.
    state.record_failure("flywheel-0.shards.flywheel.svc.cluster.local");
    state.record_failure("flywheel-0.shards.flywheel.svc.cluster.local");
    group.bench_function("one_ejected_16_shards", |b| {
        b.iter(|| black_box(state.ring()))
    });
    group.finish();
}

criterion_group!(
    benches,
    bench_ring_build,
    bench_ring_lookup,
    bench_key_position_and_classify,
    bench_ring_state_read
);
criterion_main!(benches);
