// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

//! Admission measures the time until the last
//! submission is queued, including backpressure while the worker drains sends.
//! Total time includes the remaining writes and producer shutdown. Throughput
//! is derived from the total time shown in each row.
//! The current-thread run excludes cross-thread wakeups and channel contention
//! between threads. The two-worker run lets the producer drain concurrently
//! with the caller and receipt collectors.
//!
//! Run with `cargo test --release -p iggy --lib producer_benchmark::benchmark_background_producer -- --ignored --nocapture --test-threads=1`

use super::{message, producer_on};
use crate::client_wrappers::client_wrapper::ClientWrapper;
use crate::clients::producer::{
    DeliveryReceipt, PartitionBatch, PartitionSendError, ProducerCoreBackend, SendTarget,
};
use crate::clients::producer_config::BackgroundConfig;
use crate::clients::producer_dispatcher::ProducerDispatcher;
use crate::tcp::tcp_client::TcpClient;
use iggy_common::locking::{IggyRwLock, IggyRwLockFn};
use iggy_common::{
    Identifier, IggyDuration, IggyError, IggyMessage, Partitioning,
    SendMessagesConfirmationResponse, SendMessagesResponse,
};
use std::future::ready;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};
use tokio::sync::Notify;
use tokio::task::JoinSet;
use tokio::time::timeout;

const SUBMISSIONS: usize = 8_192;
const GROUP: usize = 64;
const MAX_TASKS: usize = 16;
const WARMUP: usize = 3;
const ROUNDS: usize = 20;

#[derive(Default)]
struct ImmediateBackend {
    expected: usize,
    messages: AtomicUsize,
    writes: AtomicUsize,
    finished: Notify,
}

impl ProducerCoreBackend for ImmediateBackend {
    fn target_partition(
        &self,
        _stream: &Identifier,
        _topic: &Identifier,
        _messages: &[IggyMessage],
        _partitioning: Option<Arc<Partitioning>>,
    ) -> impl Future<Output = Result<SendTarget, IggyError>> + Send {
        ready(Ok(SendTarget::Partition(0)))
    }

    fn send_to_partition(
        &self,
        _stream: &Identifier,
        _topic: &Identifier,
        batch: PartitionBatch,
        _partitioning: Option<Arc<Partitioning>>,
        partition_id: u32,
    ) -> impl Future<Output = Result<SendMessagesResponse, PartitionSendError>> + Send {
        let count = batch.messages().len();
        let start = self.messages.fetch_add(count, Ordering::Relaxed);
        self.writes.fetch_add(1, Ordering::Relaxed);
        if start + count >= self.expected {
            self.finished.notify_one();
        }
        ready(Ok(SendMessagesResponse {
            confirmations: vec![SendMessagesConfirmationResponse {
                stream_id: 1,
                topic_id: 1,
                partition_id,
                base_offset: start as u64,
            }],
        }))
    }

    fn send_internal(
        &self,
        _stream: &Identifier,
        _topic: &Identifier,
        _messages: Vec<IggyMessage>,
        _partitioning: Option<Arc<Partitioning>>,
    ) -> impl Future<Output = Result<SendMessagesResponse, IggyError>> + Send {
        ready(Err(IggyError::InvalidConfiguration))
    }
}

#[derive(Clone, Copy, Debug)]
enum Mode {
    Background,
    Dropped,
    Deferred,
    Concurrent,
}

const MODES: [Mode; 4] = [
    Mode::Background,
    Mode::Dropped,
    Mode::Deferred,
    Mode::Concurrent,
];

impl Mode {
    const fn name(self) -> &'static str {
        match self {
            Self::Background => "background",
            Self::Dropped => "submit_dropped",
            Self::Deferred => "submit_deferred",
            Self::Concurrent => "submit_concurrent",
        }
    }
}

#[derive(Clone, Copy)]
struct Workload {
    submissions: usize,
    messages: usize,
    batch_length: usize,
}

struct Sample {
    admission: Duration,
    total: Duration,
    writes: usize,
}

impl Workload {
    fn config(self) -> BackgroundConfig {
        BackgroundConfig::builder()
            .num_shards(1)
            .batch_length(self.batch_length)
            // Zero also prevents the partition lane from combining adjacent writes.
            .batch_size(0)
            .linger_time(IggyDuration::new_from_secs(60))
            .build()
    }

    async fn measure(self, mode: Mode) -> Sample {
        let backend = Arc::new(ImmediateBackend {
            expected: self.submissions * self.messages,
            ..Default::default()
        });
        let config = self.config();
        let mut producer = producer_on(IggyRwLock::new(ClientWrapper::Tcp(TcpClient::default())));
        producer.dispatcher = Some(ProducerDispatcher::new(backend.clone(), config));

        let inputs: Vec<_> = (0..self.submissions)
            .map(|_| {
                (
                    (0..self.messages).map(|_| message(&[42; 256])).collect(),
                    Partitioning::partition_id(0),
                )
            })
            .collect();
        let mut receipts = Vec::with_capacity(match mode {
            Mode::Background | Mode::Dropped => 0,
            Mode::Deferred => self.submissions,
            Mode::Concurrent => GROUP,
        });
        let mut collectors = JoinSet::new();
        let started = Instant::now();
        for (index, (messages, route)) in inputs.into_iter().enumerate() {
            match mode {
                Mode::Background => {
                    producer
                        .send_with_partitioning(messages, Some(Arc::new(route)))
                        .await
                        .unwrap();
                }
                Mode::Dropped => drop(producer.submit(messages, route).await.unwrap()),
                Mode::Deferred => receipts.push(producer.submit(messages, route).await.unwrap()),
                Mode::Concurrent => {
                    if index % GROUP == 0 && collectors.len() == MAX_TASKS {
                        collectors.join_next().await.unwrap().unwrap();
                    }
                    receipts.push(producer.submit(messages, route).await.unwrap());
                    if receipts.len() == GROUP || index + 1 == self.submissions {
                        let first = index + 1 - receipts.len();
                        collectors.spawn(self.collect(first, std::mem::take(&mut receipts)));
                        if index + 1 < self.submissions {
                            receipts.reserve_exact(GROUP);
                        }
                    }
                }
            }
        }
        let admission = started.elapsed();
        // Shutdown merges any remaining queued sends regardless of batch_length.
        backend.finished.notified().await;
        producer.shutdown().await;
        self.collect(0, receipts).await;
        while let Some(result) = collectors.join_next().await {
            result.unwrap();
        }
        let total = started.elapsed();
        let writes = backend.writes.load(Ordering::Relaxed);
        assert_eq!(backend.messages.load(Ordering::Relaxed), backend.expected);
        assert_eq!(writes, self.submissions / self.batch_length);
        Sample {
            admission,
            total,
            writes,
        }
    }

    async fn collect(self, first: usize, receipts: Vec<DeliveryReceipt>) {
        for (index, receipt) in receipts.into_iter().enumerate() {
            let response = receipt.await.unwrap();
            let [confirmation] = response.confirmations.as_slice() else {
                panic!()
            };
            assert_eq!(confirmation.partition_id, 0);
            assert_eq!(
                confirmation.base_offset,
                ((first + index) * self.messages) as u64
            );
        }
    }

    async fn run(self, mode: Mode) -> Sample {
        timeout(Duration::from_secs(30), self.measure(mode))
            .await
            .unwrap_or_else(|_| panic!("{mode:?} did not drain"))
    }
}

#[tokio::test]
async fn given_immediate_backend_when_sending_should_drain_expected_writes_and_offsets() {
    for batch_length in [1, 32] {
        let workload = Workload {
            submissions: 96,
            messages: 3,
            batch_length,
        };
        for mode in MODES {
            workload.run(mode).await;
        }
    }
}

#[tokio::test]
#[ignore = "manual release benchmark"]
async fn benchmark_background_producer() {
    benchmark("current_thread").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "manual release benchmark"]
async fn benchmark_background_producer_multi_thread() {
    benchmark("multi_thread").await;
}

#[expect(
    clippy::assertions_on_constants,
    reason = "debug builds must compile the test but never report timings"
)]
async fn benchmark(runtime: &str) {
    assert!(!cfg!(debug_assertions), "run with --release");
    println!(
        "CSV,messages_per_submission,batch_length,mode,round,admission_ns,total_ns,writes,runtime"
    );
    for messages in [1, 10, 100] {
        for batch_length in [1, 32] {
            let workload = Workload {
                submissions: SUBMISSIONS,
                messages,
                batch_length,
            };
            let mut samples = MODES.map(|_| Vec::with_capacity(ROUNDS));
            for round in 0..WARMUP + ROUNDS {
                for position in 0..MODES.len() {
                    let index = (round + position) % MODES.len();
                    let sample = workload.run(MODES[index]).await;
                    if round >= WARMUP {
                        samples[index].push(sample);
                    }
                }
            }
            report(runtime, workload, &samples);
        }
    }
}

fn report(runtime: &str, workload: Workload, samples: &[Vec<Sample>; MODES.len()]) {
    let Workload {
        messages,
        batch_length,
        submissions,
    } = workload;
    let count = f64::from(u32::try_from(submissions).unwrap());
    let width = f64::from(u32::try_from(messages).unwrap());
    let nanos = |duration: Duration| duration.as_secs_f64() * 1e9 / count;
    let baseline = quartiles(samples[0].iter().map(|sample| nanos(sample.total)));
    println!(
        "\n{runtime}, {messages} messages/submission, {batch_length} submissions/write, max_buffer_size={} bytes",
        workload.config().max_buffer_size.as_bytes_u64()
    );
    println!(
        "Mode               Admit ns/op   Total ns/op   ns/msg    M msg/s   Writes   Msg/write   Overhead"
    );
    for (mode, runs) in MODES.into_iter().zip(samples) {
        let name = mode.name();
        let writes = runs[0].writes;
        let admission = quartiles(runs.iter().map(|sample| nanos(sample.admission)));
        let total = quartiles(runs.iter().map(|sample| nanos(sample.total)));
        for (label, index) in [("p25", 0), ("p50", 1), ("p75", 2)] {
            let admit = admission[index];
            let elapsed = total[index];
            let per_message = elapsed / width;
            let rate = 1000.0 / per_message;
            let overhead = (elapsed / baseline[index] - 1.0) * 100.0;
            println!(
                "{name:17} {label} {admit:9.1} {elapsed:12.1} {per_message:9.1} {rate:9.3} {writes:8} {:10} {overhead:+9.2}%",
                messages * batch_length
            );
        }
        for (round, sample) in runs.iter().enumerate() {
            println!(
                "CSV,{messages},{batch_length},{name},{round},{},{},{writes},{runtime}",
                sample.admission.as_nanos(),
                sample.total.as_nanos()
            );
        }
    }
}

fn quartiles(values: impl Iterator<Item = f64>) -> [f64; 3] {
    let mut sorted: Vec<_> = values.collect();
    assert!(sorted.len() >= 4, "quartiles require at least four samples");
    sorted.sort_unstable_by(f64::total_cmp);
    [1, 2, 3].map(|quarter| {
        let upper = quarter * sorted.len() / 4;
        sorted[upper - 1].midpoint(sorted[upper])
    })
}
