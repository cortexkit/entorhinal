use super::*;
use tokio::time::{advance, sleep_until};

async fn attempt(queue: &mut JoinQueue, start: Instant, error: &str) -> (Option<String>, u64) {
    let (peer, job) = queue.next().unwrap();
    sleep_until(job.at).await;
    queue.pending.remove(&peer);
    queue.retry(peer.clone(), job, error);
    (peer, start.elapsed().as_secs())
}

#[tokio::test(start_paused = true)]
async fn hub_epoch_join_retry_caps_wrap_refusal_and_resets_own_schedule() {
    let mut queue = JoinQueue::default();
    let started = Instant::now();
    queue.wake(None);
    let mut attempts = Vec::new();
    for _ in 0..9 {
        attempts.push(attempt(&mut queue, started, "fleet_wrap_refused").await.1);
    }
    assert_eq!(attempts, [0, 1, 3, 7, 15, 31, 63, 123, 183]);

    let peer = Some("peer".to_owned());
    queue.wake(peer.clone());
    assert_eq!(
        attempt(&mut queue, started, "fleet_wrap_refused").await,
        (peer.clone(), 183)
    );
    advance(Duration::from_secs(2)).await;
    let peer_deadline = queue.pending[&peer].at;
    queue.reset_own();
    assert_eq!(queue.pending[&peer].at, peer_deadline);
    queue.pending.remove(&peer);
    assert_eq!(
        attempt(&mut queue, started, "fleet_wrap_refused").await,
        (None, 185)
    );
    assert_eq!(
        attempt(&mut queue, started, "fleet_wrap_refused").await,
        (None, 186)
    );
    assert_eq!(
        attempt(&mut queue, started, "fleet_wrap_refused").await,
        (None, 188)
    );
}

#[tokio::test(start_paused = true)]
async fn hub_epoch_join_retry_other_errors_keep_their_cap() {
    let mut queue = JoinQueue::default();
    let started = Instant::now();
    queue.wake(None);
    let mut attempts = Vec::new();
    for _ in 0..12 {
        attempts.push(attempt(&mut queue, started, "vault_unavailable").await.1);
    }
    assert_eq!(attempts, [0, 1, 3, 7, 15, 31, 63, 127, 255, 511, 811, 1111]);
    // The first refusal after other errors also respects the shorter cap.
    assert_eq!(
        attempt(&mut queue, started, "fleet_wrap_refused").await.1,
        1411
    );
    assert_eq!(
        attempt(&mut queue, started, "fleet_wrap_refused").await.1,
        1471
    );
}
