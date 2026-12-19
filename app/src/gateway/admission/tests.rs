use super::*;

#[tokio::test]
async fn non_hol_dispatch_predicate_allows_ready_model_past_blocked_waiter() {
    let q = AdmissionQueue::new();
    q.set_dispatch_predicate(Arc::new(|t| t.model.as_deref() != Some("blocked-model")));
    let q_blocked = q.clone();
    let blocked = tokio::spawn(async move {
        q_blocked
            .acquire_with("k1", 512, Some("blocked-model".into()), 2, 2_000, 8)
            .await
    });
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    while q.snapshot(8, 2_000)["queued"].as_u64().unwrap_or(0) == 0 {
        assert!(tokio::time::Instant::now() < deadline);
        tokio::task::yield_now().await;
    }
    let guard = q
        .acquire_with("k2", 512, Some("fast-model".into()), 2, 0, 8)
        .await
        .unwrap();
    drop(guard);
    q.reconfigure(2, 0);
    let err = blocked.await.unwrap().unwrap_err();
    assert_eq!(err.code, "MAX_CONCURRENT_REQUESTS");
}

fn limited(group: &str, cap: u64) -> DispatchTarget {
    DispatchTarget {
        session_limit: Some(SessionLimit {
            group: group.into(),
            cap,
        }),
        ..DispatchTarget::default()
    }
}

#[tokio::test]
async fn capped_session_waiter_is_skipped_until_its_own_slot_frees() {
    let q = AdmissionQueue::new();
    let a1 = q
        .acquire_with_target("k", 0, limited("a", 1), 2, 2_000, 8)
        .await;
    let a1 = a1.unwrap();
    // Same session at its cap queues even though a global slot is free.
    let q_a = q.clone();
    let a2 = tokio::spawn(async move {
        q_a.acquire_with_target("k", 0, limited("a", 1), 2, 2_000, 8)
            .await
    });
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    while q.snapshot(8, 2_000)["queued"].as_u64().unwrap_or(0) == 0 {
        assert!(tokio::time::Instant::now() < deadline);
        tokio::task::yield_now().await;
    }
    // Another session takes the free slot past the capped waiter.
    let b = q
        .acquire_with_target("k", 0, limited("b", 1), 2, 0, 8)
        .await
        .unwrap();
    assert_eq!(q.snapshot(8, 2_000)["totalSessionLimited"], 1);
    // A capped request with the queue off fails with the session fault.
    let err = q
        .acquire_with_target("k", 0, limited("b", 1), 3, 0, 8)
        .await
        .unwrap_err();
    assert_eq!(err.code, "SESSION_CONCURRENCY_LIMIT");
    assert_eq!(err.retry_after_secs(), Some(1));
    drop(b);
    assert!(!a2.is_finished());
    // Releasing the session's own slot hands it to the queued waiter.
    drop(a1);
    let a2 = tokio::time::timeout(Duration::from_secs(2), a2)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    drop(a2);
    q.wait_idle().await;
}

async fn wait_queued(q: &AdmissionQueue, expected: u64) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    while q.snapshot(8, 5_000)["queued"].as_u64().unwrap_or(0) != expected {
        assert!(tokio::time::Instant::now() < deadline);
        tokio::task::yield_now().await;
    }
}

#[tokio::test]
async fn owner_level_rotation_across_session_groups() {
    let q = AdmissionQueue::new();
    q.reconfigure_with_session_cap(1, 5_000, 1);
    let held = q.acquire("held", 1, 0, 8).await.unwrap();
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<(&'static str, OwnedActiveGuard)>();
    for (owner, group) in [("k", "g1"), ("k", "g2"), ("j", "j1")] {
        let (q, tx) = (q.clone(), tx.clone());
        tokio::spawn(async move {
            let guard = q
                .acquire_with_target(owner, 0, limited(group, 1), 1, 5_000, 8)
                .await
                .unwrap();
            let _ = tx.send((group, guard));
        });
    }
    wait_queued(&q, 3).await;
    drop(held);
    let (first, g1) = tokio::time::timeout(Duration::from_secs(2), rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(first, "g1");
    drop(g1);
    let (second, g2) = tokio::time::timeout(Duration::from_secs(2), rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        second, "j1",
        "owner j must rotate before owner k's second group"
    );
    drop(g2);
    let (third, g3) = tokio::time::timeout(Duration::from_secs(2), rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(third, "g2");
    drop(g3);
    q.wait_idle().await;
}

#[tokio::test]
async fn session_cap_policy_changes_apply_to_active_and_queued_waiters() {
    // Disabling the cap releases queued work; enabling it counts already-active groups.
    let q = AdmissionQueue::new();
    q.reconfigure_with_session_cap(2, 5_000, 1);
    let a1 = q
        .acquire_with_target("k", 0, limited("a", 1), 2, 0, 8)
        .await
        .unwrap();
    let q2 = q.clone();
    let queued = tokio::spawn(async move {
        q2.acquire_with_target("k", 0, limited("a", 1), 2, 5_000, 8)
            .await
    });
    wait_queued(&q, 1).await;
    q.reconfigure_with_session_cap(2, 5_000, 0);
    let a2 = tokio::time::timeout(Duration::from_secs(2), queued)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    drop(a1);
    drop(a2);
    q.wait_idle().await;

    // Increasing the cap dispatches a queued waiter immediately.
    q.reconfigure_with_session_cap(2, 5_000, 1);
    let a1 = q
        .acquire_with_target("k", 0, limited("a", 1), 2, 0, 8)
        .await
        .unwrap();
    let q2 = q.clone();
    let queued = tokio::spawn(async move {
        q2.acquire_with_target("k", 0, limited("a", 1), 2, 5_000, 8)
            .await
    });
    wait_queued(&q, 1).await;
    q.reconfigure_with_session_cap(2, 5_000, 2);
    let a2 = tokio::time::timeout(Duration::from_secs(2), queued)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    drop(a1);
    drop(a2);
    q.wait_idle().await;

    // Decreasing the cap holds queued work until the group's own slot frees.
    q.reconfigure_with_session_cap(2, 5_000, 2);
    let a1 = q
        .acquire_with_target("k", 0, limited("a", 2), 2, 0, 8)
        .await
        .unwrap();
    let a2 = q
        .acquire_with_target("k", 0, limited("a", 2), 2, 0, 8)
        .await
        .unwrap();
    let q2 = q.clone();
    let queued = tokio::spawn(async move {
        q2.acquire_with_target("k", 0, limited("a", 2), 2, 5_000, 8)
            .await
    });
    wait_queued(&q, 1).await;
    q.reconfigure_with_session_cap(2, 5_000, 1);
    drop(a1);
    tokio::task::yield_now().await;
    assert!(!queued.is_finished());
    drop(a2);
    let a3 = tokio::time::timeout(Duration::from_secs(2), queued)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    drop(a3);
    q.wait_idle().await;

    // Work admitted while the cap was off still reserves its group slot once enabled.
    q.reconfigure_with_session_cap(2, 5_000, 0);
    let a1 = q
        .acquire_with_target("k", 0, limited("a", 0), 2, 0, 8)
        .await
        .unwrap();
    q.reconfigure_with_session_cap(2, 5_000, 1);
    let err = q
        .acquire_with_target("k", 0, limited("a", 0), 2, 0, 8)
        .await
        .unwrap_err();
    assert_eq!(err.code, "SESSION_CONCURRENCY_LIMIT");
    drop(a1);
    q.wait_idle().await;
}

#[test]
fn try_acquire_now_grouped_rejects_poisoned_state() {
    let q = AdmissionQueue::new();
    let poisoned = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let _guard = q.inner.state.lock().unwrap();
        panic!("poison admission state");
    }));
    assert!(poisoned.is_err());
    let err = q.try_acquire_now_grouped("k", Some("g"), 2, 1).unwrap_err();
    assert_eq!(err.code, "INTERNAL_ERROR");
    assert_eq!(err.http_status(), 500);
}

#[tokio::test]
async fn queued_timeout_uses_live_session_cap_policy() {
    // Disabling the session cap while global slots stay full returns MAX_CONCURRENT_REQUESTS.
    let q = AdmissionQueue::new();
    q.reconfigure_with_session_cap(2, 5_000, 1);
    let a1 = q
        .acquire_with_target("k", 0, limited("a", 1), 2, 0, 8)
        .await
        .unwrap();
    let b1 = q
        .acquire_with_target("k", 0, limited("b", 1), 2, 0, 8)
        .await
        .unwrap();
    let q2 = q.clone();
    let waiter = tokio::spawn(async move {
        q2.acquire_with_target("k", 0, limited("a", 1), 2, 120, 8)
            .await
    });
    wait_queued(&q, 1).await;
    q.reconfigure_with_session_cap(2, 5_000, 0);
    let err = waiter.await.unwrap().unwrap_err();
    assert_eq!(err.code, "MAX_CONCURRENT_REQUESTS");
    drop(a1);
    drop(b1);
    q.wait_idle().await;

    // Lowering the session cap while a global slot frees returns SESSION_CONCURRENCY_LIMIT.
    q.reconfigure_with_session_cap(1, 5_000, 2);
    let a1 = q
        .acquire_with_target("k", 0, limited("a", 2), 1, 0, 8)
        .await
        .unwrap();
    let q2 = q.clone();
    let waiter = tokio::spawn(async move {
        q2.acquire_with_target("k", 0, limited("a", 2), 1, 120, 8)
            .await
    });
    wait_queued(&q, 1).await;
    q.reconfigure_with_session_cap(2, 5_000, 1);
    let err = waiter.await.unwrap().unwrap_err();
    assert_eq!(err.code, "SESSION_CONCURRENCY_LIMIT");
    drop(a1);
    q.wait_idle().await;
}

#[tokio::test]
async fn poisoned_timeout_returns_internal_error_and_reclaims_waiter() {
    let q = AdmissionQueue::new();
    let held = q.acquire("k0", 1, 0, 8).await.unwrap();
    let q2 = q.clone();
    let waiter = tokio::spawn(async move { q2.acquire_with("k1", 512, None, 1, 80, 8).await });
    wait_queued(&q, 1).await;
    let poisoned = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let _guard = q.inner.state.lock().unwrap();
        panic!("poison while waiter queued");
    }));
    assert!(poisoned.is_err());
    let err = waiter.await.unwrap().unwrap_err();
    assert_eq!(err.code, "INTERNAL_ERROR");
    let snap = q.snapshot(8, 80);
    assert_eq!(
        snap["queued"], 0,
        "poisoned timeout must reclaim waiter: {snap}"
    );
    assert_eq!(
        snap["queuedBytes"], 0,
        "poisoned timeout must reclaim queued bytes: {snap}"
    );
    drop(held);
}
