#![cfg(feature = "etcd")]

use pecs_coord::{CoordError, EtcdConfig, LockConfig, LockService};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

fn connection() -> EtcdConfig {
    EtcdConfig {
        host: std::env::var("ETCD_TEST_ENDPOINT").expect("set ETCD_TEST_ENDPOINT"),
        timeout: 2,
        ..Default::default()
    }
}

fn prefix() -> String {
    format!(
        "/pecs-coord-test/{}",
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    )
}

fn service(prefix: String) -> LockService {
    LockService::new(
        connection(),
        LockConfig {
            enabled: true,
            prefix,
            lease_ttl_secs: 3,
            acquire_timeout_ms: 400,
            rpc_timeout_ms: 500,
        },
    )
    .unwrap()
}

#[tokio::test]
#[ignore = "requires isolated etcd; set ETCD_TEST_ENDPOINT"]
async fn lock_contention_renewal_drop_cancel_and_fencing() {
    tokio::time::timeout(Duration::from_secs(25), async {
        let prefix = prefix();
        let locks = service(prefix.clone());
        let first = locks.acquire("order/42").await.unwrap();
        let token = first.fencing_token();
        assert!(service(prefix.clone()).acquire("order/42").await.is_err());
        assert!(matches!(
            locks
                .acquire_with_timeout("order/42", Duration::from_millis(25))
                .await,
            Err(CoordError::Timeout(_))
        ));
        tokio::time::sleep(Duration::from_secs(7)).await;
        assert!(!first.is_lost());
        let pending = tokio::spawn({
            let locks = locks.clone();
            async move { locks.acquire("order/42").await }
        });
        tokio::time::sleep(Duration::from_millis(100)).await;
        pending.abort();
        let _ = pending.await;
        first.release().await.unwrap();
        let second = locks.acquire("order/42").await.unwrap();
        assert!(second.fencing_token() > token);
        drop(second);
        tokio::time::sleep(Duration::from_millis(200)).await;
        let third = locks.acquire("order/42").await.unwrap();
        third.release().await.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test]
#[ignore = "requires isolated etcd; set ETCD_TEST_ENDPOINT"]
async fn revoked_lease_cancels_running_work() {
    let prefix = prefix();
    let locks = service(prefix.clone());
    let guard = locks.acquire("video/project").await.unwrap();
    let token = guard.fencing_token();
    let mut client = etcd_client::Client::connect(connection().endpoints(), None)
        .await
        .unwrap();
    let keys = client
        .get(
            prefix + "/",
            Some(etcd_client::GetOptions::new().with_prefix()),
        )
        .await
        .unwrap();
    assert_eq!(keys.kvs().len(), 1);
    let lease = keys.kvs()[0].lease();
    assert_ne!(lease, 0);

    let (started, running) = tokio::sync::oneshot::channel();
    let (result, _) = tokio::join!(
        guard.run_timeout(Duration::from_secs(8), async {
            started.send(()).unwrap();
            std::future::pending::<()>().await;
        }),
        async {
            running.await.unwrap();
            client.lease_revoke(lease).await.unwrap();
        }
    );
    assert!(matches!(result, Err(CoordError::Lost(_))));
    let replacement = locks.acquire("video/project").await.unwrap();
    assert!(replacement.fencing_token() > token);
    replacement.release().await.unwrap();
}

#[tokio::test]
#[ignore = "requires isolated etcd; set ETCD_TEST_ENDPOINT"]
async fn occurrence_claim_is_atomic_and_expires() {
    let prefix = prefix();
    let first = service(prefix.clone());
    let second = service(prefix);
    let (a, b) = tokio::join!(
        first.claim_once("runs/task/1", 3),
        second.claim_once("runs/task/1", 3),
    );
    assert_ne!(a.unwrap(), b.unwrap(), "exactly one contender must claim");
    assert!(!second.claim_once("runs/task/1", 3).await.unwrap());
    assert!(second.claim_once("runs/task/2", 3).await.unwrap());
}

#[test]
fn persistent_namespace_isolated_from_lock_paths() {
    let locks = LockService::new(EtcdConfig::default(), LockConfig::enabled("/app/locks")).unwrap();
    for invalid in [
        "relative",
        "/",
        "/app",
        "/app/locks",
        "/app/locks/a",
        "/a/../b",
    ] {
        assert!(locks.persistent_kv(invalid).is_err(), "{invalid}");
    }
    assert!(locks.persistent_kv("/app/kv").is_ok());
}

#[tokio::test]
#[ignore = "requires isolated etcd; set ETCD_TEST_ENDPOINT"]
async fn persistent_cas_across_replicas_and_safe_delete() {
    let path = prefix();
    let first = service(format!("{path}/locks"));
    let second = LockService::new(
        connection(),
        LockConfig {
            prefix: format!("{path}/locks"),
            ..Default::default()
        },
    )
    .unwrap();
    let a = first.persistent_kv(format!("{path}/kv")).unwrap();
    let b = second.persistent_kv(format!("{path}/kv")).unwrap();
    assert!(a.read("counter").await.unwrap().is_none());
    let (x, y) = tokio::join!(
        a.compare_put("counter", 0, b"1"),
        b.compare_put("counter", 0, b"2"),
    );
    assert_ne!(x.unwrap(), y.unwrap());
    let (_, revision) = a.read("counter").await.unwrap().unwrap();
    let (x, y) = tokio::join!(
        a.compare_put("counter", revision, b"3"),
        b.compare_put("counter", revision, b"4"),
    );
    assert_ne!(x.unwrap(), y.unwrap());
    let (value, current) = b.read("counter").await.unwrap().unwrap();
    assert!(current > revision);
    assert!(value == b"3" || value == b"4");
    assert!(!a.compare_delete("counter", revision).await.unwrap());
    assert!(a.compare_delete("counter", 0).await.is_err());
    assert!(b.compare_delete("counter", current).await.unwrap());
    assert!(a.read("counter").await.unwrap().is_none());
    assert!(a.read("../locks").await.is_err());
}
