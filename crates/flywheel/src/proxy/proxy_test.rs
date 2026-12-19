use super::single_flight::SingleFlight;
use std::sync::Arc;
use tokio::sync::Notify;

#[tokio::test]
async fn last_holder_removes_the_flight_entry() {
    let flights = SingleFlight::new();
    let key = "proxy:test".to_owned();

    let guard = flights.lock(key.clone()).await;
    assert!(flights.contains(&key));
    drop(guard);

    assert!(!flights.contains(&key));
}

#[tokio::test]
async fn flight_entry_stays_while_another_waiter_exists() {
    let flights = Arc::new(SingleFlight::new());
    let key = "proxy:test".to_owned();

    let first = flights.lock(key.clone()).await;
    let waiter_started = Arc::new(Notify::new());
    let waiter = tokio::spawn({
        let flights = Arc::clone(&flights);
        let key = key.clone();
        let waiter_started = Arc::clone(&waiter_started);
        async move {
            waiter_started.notify_one();
            let guard = flights.lock(key).await;
            drop(guard);
        }
    });
    waiter_started.notified().await;
    tokio::task::yield_now().await;

    drop(first);
    waiter.await.unwrap();
    assert!(!flights.contains(&key));
}

#[tokio::test]
async fn cancelled_waiter_does_not_leak_the_flight_entry() {
    let flights = Arc::new(SingleFlight::new());
    let key = "proxy:cancelled".to_owned();

    let first = flights.lock(key.clone()).await;
    let waiter_started = Arc::new(Notify::new());
    let waiter = tokio::spawn({
        let flights = Arc::clone(&flights);
        let key = key.clone();
        let waiter_started = Arc::clone(&waiter_started);
        async move {
            waiter_started.notify_one();
            let _guard = flights.lock(key).await;
        }
    });
    waiter_started.notified().await;
    tokio::task::yield_now().await;

    waiter.abort();
    let _ = waiter.await;
    assert!(flights.contains(&key));

    drop(first);
    assert!(!flights.contains(&key));
}
