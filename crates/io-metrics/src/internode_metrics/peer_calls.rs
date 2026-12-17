// Copyright 2024 RustFS Team
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Accounting of the gRPC calls each internode channel has issued and not yet seen answered.
//!
//! Every outbound call touches only atomics: the channel's in-flight count and one bucket of its
//! peer's dispatch-wait histogram. The metrics collector publishes the counts periodically
//! through [`publish_internode_peer_call_metrics`], so the per-call path takes no lock, not even
//! the ones inside the metrics recorder.
//!
//! Lock order: the `PEER_CALLS` registry, then one aggregate's `channels`. An aggregate's
//! `published_wait_buckets` is taken alone, by the publisher only.

use super::{
    CLASS_LABEL, INTERNODE_DURATION_HISTOGRAM_BUCKETS_MS, INTERNODE_RPC_DISPATCH_WAIT_DURATION_MS, INTERNODE_RPC_IN_FLIGHT,
    INTERNODE_RPC_LIMIT_DELAYED_TOTAL, PEER_LABEL, SERVER_LABEL, current_server_label, normalize_peer_key,
};
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, LazyLock, Mutex, Weak};
use std::time::{Duration, Instant};

const WAIT_BUCKETS: usize = INTERNODE_DURATION_HISTOGRAM_BUCKETS_MS.len() + 1;

/// Bounds the exported peer series across topology changes: 1,024 peers on each of the three
/// channel classes. Entries whose channels are all gone are dropped first; past the bound, new
/// peers are still accounted but not exported.
const PEER_CALLS_CAPACITY: usize = 3 * 1024;

/// Peer aggregates keyed by normalized peer address and channel class.
type PeerCallsRegistry = HashMap<(String, &'static str), Arc<InternodePeerCalls>>;

static PEER_CALLS: LazyLock<Mutex<PeerCallsRegistry>> = LazyLock::new(|| Mutex::new(HashMap::new()));

/// Calls to one peer over one class of channel, aggregated across that class's connections.
pub struct InternodePeerCalls {
    peer: String,
    class: &'static str,
    limit_delayed: AtomicU64,
    wait_buckets: [AtomicU64; WAIT_BUCKETS],
    /// Touched when a channel is dialed and when metrics are published, never per call.
    channels: Mutex<Vec<Weak<InternodeChannelCalls>>>,
    /// Bucket totals already handed to the histogram; only the publisher reads or writes them.
    published_wait_buckets: Mutex<[u64; WAIT_BUCKETS]>,
}

impl InternodePeerCalls {
    fn new(peer: String, class: &'static str) -> Self {
        Self {
            peer,
            class,
            limit_delayed: AtomicU64::new(0),
            wait_buckets: std::array::from_fn(|_| AtomicU64::new(0)),
            channels: Mutex::new(Vec::new()),
            published_wait_buckets: Mutex::new([0; WAIT_BUCKETS]),
        }
    }

    fn for_peer(peer: &str, class: &'static str) -> Arc<Self> {
        let peer = normalize_peer_key(peer);
        let mut peers = PEER_CALLS.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Some(calls) = peers.get(&(peer.to_owned(), class)) {
            return Arc::clone(calls);
        }
        if peers.len() >= PEER_CALLS_CAPACITY {
            peers.retain(|_, calls| calls.live_channels() > 0);
        }
        let calls = Arc::new(Self::new(peer.to_owned(), class));
        if peers.len() < PEER_CALLS_CAPACITY {
            peers.insert((peer.to_owned(), class), Arc::clone(&calls));
        }
        calls
    }

    fn live_channels(&self) -> usize {
        let mut channels = self.channels.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        channels.retain(|channel| channel.strong_count() > 0);
        channels.len()
    }

    fn in_flight(&self) -> usize {
        let mut channels = self.channels.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        channels.retain(|channel| channel.strong_count() > 0);
        channels
            .iter()
            .filter_map(Weak::upgrade)
            .map(|channel| channel.in_flight())
            .sum()
    }

    fn record_dispatch_wait(&self, wait: Duration) {
        let wait_ms = wait.as_secs_f64() * 1000.0;
        let bucket = INTERNODE_DURATION_HISTOGRAM_BUCKETS_MS.partition_point(|bound| *bound < wait_ms);
        self.wait_buckets[bucket].fetch_add(1, Ordering::Relaxed);
    }

    /// Calls that found the channel's concurrency limit already reached when they were issued.
    pub fn limit_delayed_total(&self) -> u64 {
        self.limit_delayed.load(Ordering::Relaxed)
    }

    /// Dispatch-wait samples recorded so far, bucketed by
    /// [`INTERNODE_DURATION_HISTOGRAM_BUCKETS_MS`] plus a final overflow bucket.
    pub fn dispatch_wait_buckets(&self) -> [u64; WAIT_BUCKETS] {
        std::array::from_fn(|index| self.wait_buckets[index].load(Ordering::Relaxed))
    }

    fn publish(&self, server: &'static str) {
        metrics::gauge!(
            INTERNODE_RPC_IN_FLIGHT,
            SERVER_LABEL => server, PEER_LABEL => self.peer.clone(), CLASS_LABEL => self.class
        )
        .set(self.in_flight() as f64);
        metrics::counter!(
            INTERNODE_RPC_LIMIT_DELAYED_TOTAL,
            SERVER_LABEL => server, PEER_LABEL => self.peer.clone(), CLASS_LABEL => self.class
        )
        .absolute(self.limit_delayed_total());

        let histogram = metrics::histogram!(
            INTERNODE_RPC_DISPATCH_WAIT_DURATION_MS,
            SERVER_LABEL => server, PEER_LABEL => self.peer.clone(), CLASS_LABEL => self.class
        );
        let mut published = self
            .published_wait_buckets
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        for (bucket, total) in self.dispatch_wait_buckets().into_iter().enumerate() {
            let new_samples = total.saturating_sub(published[bucket]);
            if new_samples == 0 {
                continue;
            }
            // Replaying each bucket at its midpoint lands every sample in the same bucket of the
            // exported histogram, whose boundaries are the ones counted here.
            histogram.record_many(bucket_midpoint_ms(bucket), usize::try_from(new_samples).unwrap_or(usize::MAX));
            published[bucket] = total;
        }
    }
}

fn bucket_midpoint_ms(bucket: usize) -> f64 {
    let bounds = INTERNODE_DURATION_HISTOGRAM_BUCKETS_MS;
    match bucket {
        0 => bounds[0] / 2.0,
        bucket if bucket < bounds.len() => (bounds[bucket - 1] + bounds[bucket]) / 2.0,
        _ => bounds[bounds.len() - 1] * 2.0,
    }
}

/// Calls on one internode channel, shared by every clone of that channel.
pub struct InternodeChannelCalls {
    in_flight: AtomicUsize,
    concurrency_limit: usize,
    peer: Arc<InternodePeerCalls>,
}

impl InternodeChannelCalls {
    /// Create the accounting for a new channel to `peer` whose transport admits at most
    /// `concurrency_limit` calls at once. `class` must be a bounded channel-class constant.
    pub fn register(peer: &str, class: &'static str, concurrency_limit: usize) -> Arc<Self> {
        let peer = InternodePeerCalls::for_peer(peer, class);
        let channel = Arc::new(Self {
            in_flight: AtomicUsize::new(0),
            concurrency_limit,
            peer: Arc::clone(&peer),
        });
        peer.channels
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .push(Arc::downgrade(&channel));
        channel
    }

    /// Calls issued on this channel whose response has not arrived or been abandoned, including
    /// calls still queued behind the channel's concurrency limit.
    pub fn in_flight(&self) -> usize {
        self.in_flight.load(Ordering::Relaxed)
    }

    /// The peer-level aggregate this channel reports into.
    pub fn peer(&self) -> &Arc<InternodePeerCalls> {
        &self.peer
    }

    /// Account for a call issued on this channel. `queued_at` is when the caller started waiting
    /// for the channel to accept it.
    ///
    /// The returned [`InternodeCallInFlight`] must live as long as the call's response future;
    /// dropping it, whether the call finished or was cancelled, ends the call. The returned
    /// [`InternodeCallDispatch`] records how long the call waited once its request is first read
    /// by the transport, or once the transport discards it unsent.
    pub fn start(self: &Arc<Self>, queued_at: Instant) -> (InternodeCallInFlight, InternodeCallDispatch) {
        let earlier = self.in_flight.fetch_add(1, Ordering::Relaxed);
        if earlier >= self.concurrency_limit {
            self.peer.limit_delayed.fetch_add(1, Ordering::Relaxed);
        }
        (
            InternodeCallInFlight {
                channel: Arc::clone(self),
            },
            InternodeCallDispatch {
                peer: Arc::clone(&self.peer),
                queued_at,
            },
        )
    }
}

impl std::fmt::Debug for InternodeChannelCalls {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("InternodeChannelCalls")
            .field("peer", &self.peer.peer)
            .field("class", &self.peer.class)
            .field("in_flight", &self.in_flight())
            .field("concurrency_limit", &self.concurrency_limit)
            .finish()
    }
}

/// One call counted in its channel's in-flight total until dropped.
pub struct InternodeCallInFlight {
    channel: Arc<InternodeChannelCalls>,
}

impl Drop for InternodeCallInFlight {
    fn drop(&mut self) {
        self.channel.in_flight.fetch_sub(1, Ordering::Relaxed);
    }
}

/// The wait of one call between being issued and its request leaving for the peer.
///
/// The wait is recorded once: when [`sent`](Self::sent) is called, or when the dispatch is
/// dropped unsent. A call whose caller gave up while it was still queued is dropped by the
/// transport when the call reaches the head of the queue, so its wait still counts, and the
/// longest waits are not lost when the channel is saturated.
pub struct InternodeCallDispatch {
    peer: Arc<InternodePeerCalls>,
    queued_at: Instant,
}

impl InternodeCallDispatch {
    /// Record that the transport has started sending the call's request.
    pub fn sent(self) {
        drop(self);
    }
}

impl Drop for InternodeCallDispatch {
    fn drop(&mut self) {
        self.peer.record_dispatch_wait(self.queued_at.elapsed());
    }
}

/// Publish the in-flight gauge, limit-delay counter and dispatch-wait histogram of every peer.
///
/// Called periodically by the metrics collector. Histogram samples recorded since the previous
/// publication are replayed into the metrics recorder here, off the call path.
pub fn publish_internode_peer_call_metrics() {
    if !crate::metrics_enabled() {
        return;
    }
    let peers: Vec<_> = PEER_CALLS
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .values()
        .cloned()
        .collect();
    let server = current_server_label();
    for peer in peers {
        peer.publish(server);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use metrics_util::debugging::{DebugValue, DebuggingRecorder};

    fn unique_peer(name: &str) -> String {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        format!("http://{name}-{}:9000", NEXT.fetch_add(1, Ordering::Relaxed))
    }

    #[test]
    fn in_flight_returns_to_zero_after_calls_finish_or_are_abandoned() {
        let channel = InternodeChannelCalls::register(&unique_peer("finish"), "control", 8);
        let (first, first_dispatch) = channel.start(Instant::now());
        let (second, second_dispatch) = channel.start(Instant::now());
        assert_eq!(channel.in_flight(), 2);
        assert_eq!(channel.peer().in_flight(), 2);

        first_dispatch.sent();
        drop(first);
        assert_eq!(channel.peer().dispatch_wait_buckets().iter().sum::<u64>(), 1);
        // A call cancelled before its request was sent still ends, and the time it spent
        // queued still counts as dispatch wait.
        drop(second);
        assert_eq!(channel.peer().dispatch_wait_buckets().iter().sum::<u64>(), 1);
        drop(second_dispatch);

        assert_eq!(channel.in_flight(), 0);
        assert_eq!(channel.peer().in_flight(), 0);
        assert_eq!(channel.peer().dispatch_wait_buckets().iter().sum::<u64>(), 2);
    }

    #[test]
    fn calls_beyond_the_concurrency_limit_count_as_delayed() {
        let channel = InternodeChannelCalls::register(&unique_peer("limit"), "bulk", 2);
        let calls: Vec<_> = (0..5).map(|_| channel.start(Instant::now())).collect();
        assert_eq!(channel.peer().limit_delayed_total(), 3);
        drop(calls);
        let _after = channel.start(Instant::now());
        assert_eq!(channel.peer().limit_delayed_total(), 3);
    }

    #[test]
    fn channels_to_one_peer_and_class_share_one_aggregate() {
        let peer = unique_peer("pool");
        let first = InternodeChannelCalls::register(&peer, "control", 8);
        let second = InternodeChannelCalls::register(&format!("{peer}/data/disk1"), "control", 8);
        let bulk = InternodeChannelCalls::register(&peer, "bulk", 8);
        assert!(Arc::ptr_eq(first.peer(), second.peer()));
        assert!(!Arc::ptr_eq(first.peer(), bulk.peer()));

        let _a = first.start(Instant::now());
        let b = second.start(Instant::now());
        assert_eq!(first.peer().in_flight(), 2);
        drop(second);
        // A channel evicted while a call is outstanding keeps counting that call until it ends.
        assert_eq!(first.peer().in_flight(), 2);
        drop(b);
        assert_eq!(first.peer().in_flight(), 1);
        assert_eq!(first.peer().live_channels(), 1);
    }

    #[test]
    fn dispatch_wait_lands_in_the_bucket_holding_its_duration() {
        let peers = InternodePeerCalls::new("http://bucket:9000".to_owned(), "control");
        peers.record_dispatch_wait(Duration::from_micros(5));
        peers.record_dispatch_wait(Duration::from_micros(10));
        peers.record_dispatch_wait(Duration::from_millis(3));
        peers.record_dispatch_wait(Duration::from_secs(600));
        let buckets = peers.dispatch_wait_buckets();
        // Upper bounds are inclusive: 0.01 ms falls in the first bucket.
        assert_eq!(buckets[0], 2);
        let three_ms = INTERNODE_DURATION_HISTOGRAM_BUCKETS_MS
            .iter()
            .position(|bound| *bound == 3.0)
            .expect("3 ms boundary");
        assert_eq!(buckets[three_ms], 1);
        assert_eq!(buckets[WAIT_BUCKETS - 1], 1);
        for bucket in 0..WAIT_BUCKETS {
            let midpoint = bucket_midpoint_ms(bucket);
            assert_eq!(
                INTERNODE_DURATION_HISTOGRAM_BUCKETS_MS.partition_point(|bound| *bound < midpoint),
                bucket,
                "midpoint of bucket {bucket} must replay into the same bucket"
            );
        }
    }

    #[test]
    fn publication_exports_only_new_wait_samples() {
        let peer = unique_peer("publish");
        let channel = InternodeChannelCalls::register(&peer, "control", 1);
        let (_held, dispatch) = channel.start(Instant::now());
        dispatch.sent();
        // Still queued, so its wait is not recorded yet.
        let (_delayed, _delayed_dispatch) = channel.start(Instant::now());

        let recorder = DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();
        let previously_enabled = crate::metrics_enabled();
        crate::set_metrics_enabled(true);
        metrics::with_local_recorder(&recorder, || {
            channel.peer().publish("node-a");
            channel.peer().publish("node-a");
        });
        crate::set_metrics_enabled(previously_enabled);

        let entries = snapshotter.snapshot().into_vec();
        let value = |name: &str| {
            entries
                .iter()
                .find(|(key, _, _, _)| {
                    key.key().name() == name && key.key().labels().any(|label| label.value() == normalize_peer_key(&peer))
                })
                .map(|(_, _, _, value)| value)
                .unwrap_or_else(|| panic!("{name} must be published"))
        };
        assert!(matches!(value(INTERNODE_RPC_IN_FLIGHT), DebugValue::Gauge(v) if v.into_inner() == 2.0));
        assert!(matches!(value(INTERNODE_RPC_LIMIT_DELAYED_TOTAL), DebugValue::Counter(1)));
        assert!(matches!(value(INTERNODE_RPC_DISPATCH_WAIT_DURATION_MS), DebugValue::Histogram(samples) if samples.len() == 1));
    }
}
