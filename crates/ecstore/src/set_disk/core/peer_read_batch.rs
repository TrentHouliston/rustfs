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

//! Per-server batching of a metadata sweep's remote `read_version` calls.
//!
//! A metadata fan-out knows every drive it will ask before it asks any of them.
//! Before it spawns its per-drive reads, it plans one `ReadVersions` call per
//! remote server that holds two or more of the sweep's drives. A driver task
//! starts that call and routes each streamed item to the read of the drive it
//! names, so every per-drive read still completes on its own: the fan-out's
//! quorum, early-stop and straggler logic sees the same per-drive results as
//! with unary calls, in the order the drives answer.
//!
//! Each per-drive read keeps its own metadata timeout and per-drive health
//! accounting (`RemoteDisk::read_version_from_batch`). When the batch fails
//! before an item answered, that item falls back to the unary RPC. When the
//! fan-out stops waiting and drops its outstanding reads, the last dropped
//! read aborts the driver, which drops the stream and resets the call; the
//! server then drops the reads it has not finished.

use crate::cluster::rpc::remote_disk::{BatchedReadVersion, decode_read_versions_result};
use crate::disk::disk_store::get_drive_metadata_timeout;
use crate::disk::{Disk, DiskAPI, DiskStore};
use crate::layout::disks_layout::MAX_ERASURE_SET_DRIVE_COUNT;
use crate::set_disk::{DiskError, FileInfo, ReadOptions};
use futures::{Stream, StreamExt};
use rustfs_protos::proto_gen::node_service::{ReadVersionsItem, ReadVersionsResult};
use smallvec::SmallVec;
use std::sync::{Arc, OnceLock};
use tokio::sync::oneshot;

/// Turns per-server batching of metadata reads on (default) or off.
pub(in crate::set_disk) const ENV_RUSTFS_METADATA_READ_PEER_BATCH: &str = "RUSTFS_METADATA_READ_PEER_BATCH";
const DEFAULT_RUSTFS_METADATA_READ_PEER_BATCH: bool = true;

/// A server needs at least this many of a sweep's drives for a batch to save a call.
const MIN_BATCH_ITEMS: usize = 2;

const METRIC_METADATA_READ_PEER_BATCH_TOTAL: &str = "rustfs_metadata_read_peer_batch_total";

/// Counts batch outcomes: `started`, then `completed`, or the failure that sent
/// the batch's unanswered items to the unary RPC (`unsupported`,
/// `start_failed`, `timeout`, `stream_failed`, `protocol_error`).
fn record_peer_batch_event(event: &'static str) {
    metrics::counter!(METRIC_METADATA_READ_PEER_BATCH_TOTAL, "event" => event).increment(1);
}

type Senders = SmallVec<[Option<oneshot::Sender<BatchedReadVersion>>; MAX_ERASURE_SET_DRIVE_COUNT]>;

fn peer_batch_enabled() -> bool {
    let enabled = || rustfs_utils::get_env_bool(ENV_RUSTFS_METADATA_READ_PEER_BATCH, DEFAULT_RUSTFS_METADATA_READ_PEER_BATCH);

    #[cfg(test)]
    {
        enabled()
    }

    #[cfg(not(test))]
    {
        static ENABLED: OnceLock<bool> = OnceLock::new();
        *ENABLED.get_or_init(enabled)
    }
}

/// Aborts a batch's driver once no read is waiting on the batch.
struct PeerReadBatchDriver(tokio::task::AbortHandle);

impl Drop for PeerReadBatchDriver {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// One drive's place in a per-server batch, handed to that drive's read.
pub(in crate::set_disk) struct PeerReadBatchSlot {
    driver: Arc<PeerReadBatchDriver>,
    outcome: oneshot::Receiver<BatchedReadVersion>,
}

impl PeerReadBatchSlot {
    async fn outcome(self) -> BatchedReadVersion {
        let Self { driver, outcome } = self;
        let outcome = outcome
            .await
            .unwrap_or_else(|_| BatchedReadVersion::Unavailable(DiskError::other("read_versions batch ended")));
        drop(driver);
        outcome
    }

    /// Completes this drive's read from the batch, with the drive's own
    /// timeout and health accounting.
    pub(in crate::set_disk) async fn read(
        self,
        disk: &DiskStore,
        bucket: &str,
        object: &str,
        version_id: &str,
        opts: &ReadOptions,
    ) -> crate::disk::error::Result<FileInfo> {
        match disk.as_ref() {
            Disk::Remote(remote) => {
                remote
                    .read_version_from_batch(self.outcome(), bucket, object, version_id, opts)
                    .await
            }
            #[cfg(test)]
            _ => match self.outcome().await {
                BatchedReadVersion::Reply(result) => *result,
                BatchedReadVersion::Rejected(error) => Err(error),
                // Mirrors `RemoteDisk::read_version_from_batch`.
                BatchedReadVersion::Unavailable(DiskError::Timeout) => Err(DiskError::Timeout),
                BatchedReadVersion::Unavailable(_) => disk.read_version("", bucket, object, version_id, opts).await,
            },
            #[cfg(not(test))]
            _ => disk.read_version("", bucket, object, version_id, opts).await,
        }
    }
}

/// Plans one `ReadVersions` batch per remote server among `candidates` and
/// starts each batch's call. Returns, per drive index of `disks`, the slot its
/// read must complete from, or `None` when the drive is read alone (local
/// drives, drives the unary path must handle, servers with a single drive).
pub(in crate::set_disk) async fn plan_peer_read_batches(
    disks: &[Option<DiskStore>],
    candidates: &[usize],
    bucket: &str,
    object: &str,
    version_id: &str,
    opts: ReadOptions,
) -> SmallVec<[Option<PeerReadBatchSlot>; MAX_ERASURE_SET_DRIVE_COUNT]> {
    let mut slots = SmallVec::new();
    slots.resize_with(disks.len(), || None);
    if candidates.len() < MIN_BATCH_ITEMS || !peer_batch_enabled() {
        return slots;
    }

    struct Group<'a> {
        server: &'a str,
        members: SmallVec<[(usize, &'a DiskStore); MAX_ERASURE_SET_DRIVE_COUNT]>,
    }
    let mut groups = SmallVec::<[Group<'_>; 4]>::new();
    for &index in candidates {
        let Some(Some(disk)) = disks.get(index) else {
            continue;
        };
        let Some(server) = batch_server(disk, object) else {
            continue;
        };
        match groups.iter_mut().find(|group| group.server == server) {
            Some(group) => group.members.push((index, disk)),
            None => groups.push(Group {
                server,
                members: smallvec::smallvec![(index, disk)],
            }),
        }
    }

    for group in groups.into_iter().filter(|group| group.members.len() >= MIN_BATCH_ITEMS) {
        let mut items = Vec::with_capacity(group.members.len());
        let mut senders = Senders::new();
        let mut receivers = SmallVec::<[_; MAX_ERASURE_SET_DRIVE_COUNT]>::new();
        for (item_index, &(disk_index, disk)) in group.members.iter().enumerate() {
            // A set has at most MAX_ERASURE_SET_DRIVE_COUNT drives, so every index fits.
            let Ok(item_index) = u32::try_from(item_index) else {
                break;
            };
            items.push(ReadVersionsItem {
                item_index,
                disk: batch_disk_ref(disk).await,
                volume: bucket.to_owned(),
                path: object.to_owned(),
                version_id: version_id.to_owned(),
            });
            let (tx, rx) = oneshot::channel();
            senders.push(Some(tx));
            receivers.push((disk_index, rx));
        }
        let representative = Arc::clone(group.members[0].1);
        let task = tokio::spawn(crate::cluster::rpc::with_captured_request_id(drive_peer_read_batch(
            representative,
            items,
            senders,
            opts,
        )));
        let driver = Arc::new(PeerReadBatchDriver(task.abort_handle()));
        for (disk_index, outcome) in receivers {
            slots[disk_index] = Some(PeerReadBatchSlot {
                driver: Arc::clone(&driver),
                outcome,
            });
        }
    }
    slots
}

fn batch_server<'a>(disk: &'a DiskStore, _object: &str) -> Option<&'a str> {
    match disk.as_ref() {
        Disk::Remote(remote) if remote.read_versions_batch_eligible() => Some(remote.addr.as_str()),
        #[cfg(test)]
        Disk::Local(_) if test_hooks::local_batch_enabled(_object) => Some(test_hooks::LOCAL_SERVER),
        _ => None,
    }
}

async fn batch_disk_ref(disk: &DiskStore) -> String {
    match disk.as_ref() {
        Disk::Remote(remote) => remote.read_versions_disk_ref().await,
        _ => disk.endpoint().to_string(),
    }
}

async fn drive_peer_read_batch(representative: DiskStore, items: Vec<ReadVersionsItem>, mut senders: Senders, opts: ReadOptions) {
    let deadline = batch_deadline(get_drive_metadata_timeout());
    let started = match representative.as_ref() {
        Disk::Remote(remote) => until_deadline(deadline, remote.start_read_versions(items, &opts))
            .await
            .unwrap_or(Err(DiskError::Timeout)),
        #[cfg(test)]
        _ => {
            let stream = test_hooks::serve_locally(&representative, items, opts).await;
            route_read_versions_stream(stream, &mut senders, deadline).await;
            return;
        }
        #[cfg(not(test))]
        _ => Err(DiskError::Unexpected),
    };
    match started {
        Ok(stream) => {
            record_peer_batch_event("started");
            route_read_versions_stream(stream, &mut senders, deadline).await;
        }
        Err(error) => {
            record_peer_batch_event(match error {
                DiskError::UnsupportedDisk => "unsupported",
                _ => "start_failed",
            });
            fail_remaining(&mut senders, &error);
        }
    }
}

/// A zero metadata timeout means no timeout, as on the unary path.
fn batch_deadline(timeout: std::time::Duration) -> Option<tokio::time::Instant> {
    (!timeout.is_zero()).then(|| tokio::time::Instant::now() + timeout)
}

async fn until_deadline<F: std::future::Future>(deadline: Option<tokio::time::Instant>, future: F) -> Option<F::Output> {
    match deadline {
        Some(deadline) => tokio::time::timeout_at(deadline, future).await.ok(),
        None => Some(future.await),
    }
}

/// Routes each streamed item to the read of the drive it names, as it arrives.
/// A transport error, a stream that ends early or exceeds `deadline`, or a
/// response for an unknown or repeated item fails every item still waiting.
pub(in crate::set_disk) async fn route_read_versions_stream<S>(
    mut stream: S,
    senders: &mut [Option<oneshot::Sender<BatchedReadVersion>>],
    deadline: Option<tokio::time::Instant>,
) where
    S: Stream<Item = Result<ReadVersionsResult, tonic::Status>> + Unpin,
{
    let mut waiting = senders.iter().filter(|sender| sender.is_some()).count();
    while waiting > 0 {
        let Some(next) = until_deadline(deadline, stream.next()).await else {
            record_peer_batch_event("timeout");
            return fail_remaining(senders, &DiskError::Timeout);
        };
        match next {
            Some(Ok(result)) => {
                let sender = usize::try_from(result.item_index)
                    .ok()
                    .and_then(|index| senders.get_mut(index))
                    .and_then(Option::take);
                let Some(sender) = sender else {
                    record_peer_batch_event("protocol_error");
                    return fail_remaining(senders, &DiskError::other("read_versions reply for an unknown or repeated item"));
                };
                let _ = sender.send(decode_read_versions_result(result));
                waiting -= 1;
            }
            Some(Err(status)) => {
                record_peer_batch_event("stream_failed");
                return fail_remaining(senders, &status.into());
            }
            None => {
                record_peer_batch_event("protocol_error");
                return fail_remaining(senders, &DiskError::other("read_versions stream ended before every item"));
            }
        }
    }
    record_peer_batch_event("completed");
}

fn fail_remaining(senders: &mut [Option<oneshot::Sender<BatchedReadVersion>>], error: &DiskError) {
    for sender in senders.iter_mut().filter_map(Option::take) {
        let _ = sender.send(BatchedReadVersion::Unavailable(error.clone()));
    }
}

/// Lets fan-out tests batch local drives through an in-process stand-in for
/// the server, keyed by object name so concurrent tests stay independent.
#[cfg(test)]
pub(in crate::set_disk) mod test_hooks {
    use super::*;
    use std::collections::HashMap;
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    pub(super) const LOCAL_SERVER: &str = "test-local-batch-server";

    #[derive(Default)]
    pub(in crate::set_disk) struct LocalBatchState {
        /// Server-side delay per drive endpoint, applied inside the batch.
        pub delays: Mutex<HashMap<String, Duration>>,
        pub batches_started: AtomicUsize,
        pub items_started: AtomicUsize,
        pub items_finished: AtomicUsize,
        pub streams_dropped: AtomicUsize,
    }

    fn registry() -> &'static Mutex<HashMap<String, Arc<LocalBatchState>>> {
        static REGISTRY: OnceLock<Mutex<HashMap<String, Arc<LocalBatchState>>>> = OnceLock::new();
        REGISTRY.get_or_init(Default::default)
    }

    /// Batches local drives for reads of `object` until the guard is dropped.
    pub(in crate::set_disk) fn enable_local_batch(object: &str) -> LocalBatchGuard {
        let state = Arc::new(LocalBatchState::default());
        registry().lock().unwrap().insert(object.to_owned(), Arc::clone(&state));
        LocalBatchGuard {
            object: object.to_owned(),
            state,
        }
    }

    pub(in crate::set_disk) struct LocalBatchGuard {
        object: String,
        pub state: Arc<LocalBatchState>,
    }

    impl Drop for LocalBatchGuard {
        fn drop(&mut self) {
            registry().lock().unwrap().remove(&self.object);
        }
    }

    pub(super) fn local_batch_enabled(object: &str) -> bool {
        registry().lock().unwrap().contains_key(object)
    }

    struct DropCounter(Arc<LocalBatchState>);

    impl Drop for DropCounter {
        fn drop(&mut self) {
            self.0.streams_dropped.fetch_add(1, Ordering::SeqCst);
        }
    }

    /// Serves a batch the way the node service does: every item reads its
    /// drive in parallel and the stream yields items in completion order.
    pub(super) async fn serve_locally(
        representative: &DiskStore,
        items: Vec<ReadVersionsItem>,
        opts: ReadOptions,
    ) -> std::pin::Pin<Box<dyn Stream<Item = Result<ReadVersionsResult, tonic::Status>> + Send>> {
        let _ = representative;
        let object = items.first().map(|item| item.path.clone()).unwrap_or_default();
        let state = registry().lock().unwrap().get(&object).cloned().unwrap_or_default();
        state.batches_started.fetch_add(1, Ordering::SeqCst);
        let disks = LOCAL_DISKS.lock().unwrap().clone();
        let reads = futures::stream::FuturesUnordered::new();
        for item in items {
            let disk = disks.get(&item.disk).cloned();
            let delay = state.delays.lock().unwrap().get(&item.disk).copied();
            let state = Arc::clone(&state);
            reads.push(async move {
                state.items_started.fetch_add(1, Ordering::SeqCst);
                if let Some(delay) = delay {
                    tokio::time::sleep(delay).await;
                }
                let result = match disk {
                    Some(disk) => disk.read_version("", &item.volume, &item.path, &item.version_id, &opts).await,
                    None => Err(DiskError::DiskNotFound),
                };
                state.items_finished.fetch_add(1, Ordering::SeqCst);
                Ok(read_versions_result(item.item_index, result))
            });
        }
        let guard = DropCounter(state);
        Box::pin(reads.map(move |item| {
            let _ = &guard;
            item
        }))
    }

    static LOCAL_DISKS: std::sync::LazyLock<Mutex<HashMap<String, DiskStore>>> = std::sync::LazyLock::new(Default::default);

    /// Makes `disks` reachable by endpoint for the in-process server.
    pub(in crate::set_disk) fn register_local_disks(disks: &[Option<DiskStore>]) {
        let mut registered = LOCAL_DISKS.lock().unwrap();
        for disk in disks.iter().flatten() {
            registered.insert(disk.endpoint().to_string(), disk.clone());
        }
    }

    pub(in crate::set_disk) fn read_versions_result(
        item_index: u32,
        result: crate::disk::error::Result<FileInfo>,
    ) -> ReadVersionsResult {
        match result {
            Ok(file_info) => ReadVersionsResult {
                item_index,
                success: true,
                error: None,
                file_info_bin: rmp_serde::to_vec(&file_info).expect("encode FileInfo").into(),
            },
            Err(error) => ReadVersionsResult {
                item_index,
                success: false,
                error: Some(error.into()),
                file_info_bin: Default::default(),
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::test_hooks::read_versions_result;
    use super::*;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::Duration;
    use tokio::sync::mpsc;

    /// A version that passes the decode boundary's metadata validation.
    fn file_info(name: &str) -> FileInfo {
        let mut file_info = FileInfo::new(name, 2, 2);
        file_info.volume = "bucket".to_owned();
        file_info.name = name.to_owned();
        file_info.size = 1;
        file_info.erasure.index = 1;
        file_info.version_id = Some(uuid::Uuid::new_v4());
        file_info.is_latest = true;
        file_info.data_dir = Some(uuid::Uuid::new_v4());
        file_info.mod_time = Some(time::OffsetDateTime::now_utc());
        file_info.metadata.insert("etag".to_owned(), "etag-1".to_owned());
        file_info.add_object_part(1, "part-etag".to_owned(), 1, file_info.mod_time, 1, None, None);
        file_info
    }

    fn channels(count: usize) -> (Senders, Vec<oneshot::Receiver<BatchedReadVersion>>) {
        let mut senders = Senders::new();
        let mut receivers = Vec::new();
        for _ in 0..count {
            let (tx, rx) = oneshot::channel();
            senders.push(Some(tx));
            receivers.push(rx);
        }
        (senders, receivers)
    }

    fn reply(outcome: BatchedReadVersion) -> crate::disk::error::Result<FileInfo> {
        match outcome {
            BatchedReadVersion::Reply(result) => *result,
            BatchedReadVersion::Rejected(error) => Err(error),
            BatchedReadVersion::Unavailable(error) => panic!("expected a reply, batch failed: {error:?}"),
        }
    }

    fn far_deadline() -> Option<tokio::time::Instant> {
        Some(tokio::time::Instant::now() + Duration::from_secs(30))
    }

    /// An item is delivered as soon as the server streams it, while earlier
    /// items of the same batch are still outstanding.
    #[tokio::test]
    async fn items_reach_their_reads_in_completion_order() {
        let (tx, rx) = mpsc::unbounded_channel();
        let (mut senders, mut receivers) = channels(3);
        let router = tokio::spawn(async move {
            route_read_versions_stream(tokio_stream::wrappers::UnboundedReceiverStream::new(rx), &mut senders, far_deadline())
                .await;
        });
        tx.send(Ok(read_versions_result(2, Ok(file_info("object"))))).unwrap();
        let third = receivers.pop().unwrap();
        assert_eq!(reply(third.await.unwrap()).unwrap().name, "object");
        assert!(receivers[0].try_recv().is_err(), "item 0 has not been streamed yet");
        assert!(receivers[1].try_recv().is_err(), "item 1 has not been streamed yet");
        tx.send(Ok(read_versions_result(0, Err(DiskError::FileNotFound)))).unwrap();
        tx.send(Ok(read_versions_result(1, Ok(file_info("object"))))).unwrap();
        let second = receivers.pop().unwrap();
        let first = receivers.pop().unwrap();
        assert!(matches!(reply(first.await.unwrap()), Err(DiskError::FileNotFound)));
        assert!(reply(second.await.unwrap()).is_ok());
        router.await.unwrap();
    }

    /// One drive's error answer fails only that drive's read.
    #[tokio::test]
    async fn a_drive_error_stays_with_its_item() {
        let stream = futures::stream::iter(vec![
            Ok(read_versions_result(0, Err(DiskError::FaultyDisk))),
            Ok(read_versions_result(1, Ok(file_info("object")))),
            Ok(read_versions_result(2, Err(DiskError::FileVersionNotFound))),
        ]);
        let (mut senders, receivers) = channels(3);
        route_read_versions_stream(stream, &mut senders, far_deadline()).await;
        let mut outcomes = Vec::new();
        for receiver in receivers {
            outcomes.push(reply(receiver.await.unwrap()));
        }
        assert!(matches!(outcomes[0], Err(DiskError::FaultyDisk)));
        assert_eq!(outcomes[1].as_ref().unwrap().name, "object");
        assert!(matches!(outcomes[2], Err(DiskError::FileVersionNotFound)));
    }

    /// A transport failure part-way fails only the items still waiting, as
    /// unavailable, so their reads fall back to the unary RPC.
    #[tokio::test]
    async fn a_broken_stream_marks_only_unanswered_items_unavailable() {
        let stream = futures::stream::iter(vec![
            Ok(read_versions_result(1, Ok(file_info("object")))),
            Err(tonic::Status::unavailable("connection reset")),
        ]);
        let (mut senders, mut receivers) = channels(3);
        route_read_versions_stream(stream, &mut senders, far_deadline()).await;
        assert!(reply(receivers.remove(1).await.unwrap()).is_ok());
        for receiver in receivers {
            assert!(matches!(receiver.await.unwrap(), BatchedReadVersion::Unavailable(_)));
        }
    }

    /// A stream that ends early, or answers an item twice or one it never
    /// asked for, cannot leave a read waiting.
    #[tokio::test]
    async fn protocol_violations_release_every_waiting_item() {
        for stream in [
            vec![Ok(read_versions_result(0, Ok(file_info("object"))))],
            vec![
                Ok(read_versions_result(0, Ok(file_info("object")))),
                Ok(read_versions_result(0, Ok(file_info("object")))),
            ],
            vec![Ok(read_versions_result(7, Ok(file_info("object"))))],
        ] {
            let (mut senders, receivers) = channels(2);
            route_read_versions_stream(futures::stream::iter(stream), &mut senders, far_deadline()).await;
            assert!(senders.iter().all(Option::is_none));
            for receiver in receivers {
                // Each receiver resolves: a reply or the batch's failure.
                receiver.await.expect("every waiting item is released");
            }
        }
    }

    /// A stalled batch gives up at its deadline and marks the waiting items
    /// timed out; it never blocks a read beyond the drive metadata timeout.
    #[tokio::test(start_paused = true)]
    async fn a_stalled_batch_times_out_waiting_items() {
        let stream =
            futures::stream::iter(vec![Ok(read_versions_result(0, Ok(file_info("object"))))]).chain(futures::stream::pending());
        let (mut senders, mut receivers) = channels(2);
        let deadline = Some(tokio::time::Instant::now() + Duration::from_secs(5));
        route_read_versions_stream(Box::pin(stream), &mut senders, deadline).await;
        assert!(reply(receivers.remove(0).await.unwrap()).is_ok());
        assert!(matches!(
            receivers.remove(0).await.unwrap(),
            BatchedReadVersion::Unavailable(DiskError::Timeout)
        ));
    }

    /// A zero metadata timeout disables the batch deadline, as it disables
    /// the unary timeout: a slow item is waited for, not failed at once.
    #[tokio::test(start_paused = true)]
    async fn a_zero_metadata_timeout_waits_for_slow_items() {
        assert!(batch_deadline(Duration::ZERO).is_none());
        assert!(batch_deadline(Duration::from_secs(5)).is_some());
        let stream = futures::stream::once(async {
            tokio::time::sleep(Duration::from_secs(3600)).await;
            Ok(read_versions_result(0, Ok(file_info("object"))))
        });
        let (mut senders, mut receivers) = channels(1);
        route_read_versions_stream(Box::pin(stream), &mut senders, batch_deadline(Duration::ZERO)).await;
        assert!(reply(receivers.remove(0).await.unwrap()).is_ok());
    }

    /// Dropping every read of a batch aborts its driver, which drops the
    /// stream (resetting the call) before the server finished.
    #[tokio::test]
    async fn dropping_every_read_resets_the_stream() {
        struct OnDrop(Arc<AtomicBool>);
        impl Drop for OnDrop {
            fn drop(&mut self) {
                self.0.store(true, Ordering::SeqCst);
            }
        }
        let dropped = Arc::new(AtomicBool::new(false));
        let stream_dropped = OnDrop(Arc::clone(&dropped));
        let (mut senders, mut receivers) = channels(2);
        let task = tokio::spawn(async move {
            let stream = futures::stream::pending::<Result<ReadVersionsResult, tonic::Status>>().map(move |item| {
                let _ = &stream_dropped;
                item
            });
            route_read_versions_stream(Box::pin(stream), &mut senders, far_deadline()).await;
        });
        let driver = Arc::new(PeerReadBatchDriver(task.abort_handle()));
        let second = PeerReadBatchSlot {
            driver: Arc::clone(&driver),
            outcome: receivers.pop().unwrap(),
        };
        let first = PeerReadBatchSlot {
            driver,
            outcome: receivers.pop().unwrap(),
        };
        let first_read = tokio::spawn(first.outcome());
        tokio::task::yield_now().await;
        first_read.abort();
        let _ = first_read.await;
        tokio::task::yield_now().await;
        assert!(!dropped.load(Ordering::SeqCst), "a read still waits, so the batch stays open");
        drop(second);
        let _ = task.await;
        assert!(dropped.load(Ordering::SeqCst), "the last dropped read resets the stream");
    }

    /// Batching is off with the setting off, and never plans a batch for
    /// drives the unary path must handle on its own.
    #[tokio::test]
    async fn planning_respects_the_setting_and_skips_local_drives() {
        let dir = tempfile::tempdir().unwrap();
        let endpoint = crate::disk::endpoint::Endpoint::try_from(dir.path().to_str().unwrap()).unwrap();
        let disk = crate::disk::new_disk(
            &endpoint,
            &crate::disk::DiskOption {
                cleanup: false,
                health_check: false,
            },
        )
        .await
        .unwrap();
        let disks = vec![Some(disk.clone()), Some(disk)];
        let slots = plan_peer_read_batches(&disks, &[0, 1], "bucket", "object", "", ReadOptions::default()).await;
        assert!(slots.iter().all(Option::is_none), "local drives are read directly");

        let _hook = test_hooks::enable_local_batch("object-batched");
        temp_env::async_with_vars([(ENV_RUSTFS_METADATA_READ_PEER_BATCH, Some("false"))], async {
            let slots = plan_peer_read_batches(&disks, &[0, 1], "bucket", "object-batched", "", ReadOptions::default()).await;
            assert!(slots.iter().all(Option::is_none), "the setting turns batching off");
        })
        .await;
        let slots = plan_peer_read_batches(&disks, &[0, 1], "bucket", "object-batched", "", ReadOptions::default()).await;
        assert!(slots.iter().all(Option::is_some), "two drives of one server share a batch");
        let slots = plan_peer_read_batches(&disks, &[1], "bucket", "object-batched", "", ReadOptions::default()).await;
        assert!(slots.iter().all(Option::is_none), "a lone drive is read on its own");
    }
}
