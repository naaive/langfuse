use std::time::Duration;

use tokio::sync::mpsc;

use crate::db::ClickhouseClient;
use crate::ingestion::events::ChRecord;
use crate::shutdown::ShutdownState;

/// Handle the HTTP layer uses to enqueue records for asynchronous persistence.
pub type IngestSender = mpsc::Sender<ChRecord>;

/// Spawns the background ingestion worker and returns the sender used to enqueue
/// records. This is the "worker" half of the single binary: it batches records
/// and flushes them to ClickHouse, decoupling request latency from CH write
/// latency the same way the standalone TS worker + ClickhouseWriter do.
pub fn spawn(
    clickhouse: ClickhouseClient,
    capacity: usize,
    batch_size: usize,
    flush_interval: Duration,
    shutdown: ShutdownState,
) -> (IngestSender, tokio::task::JoinHandle<()>) {
    let (tx, rx) = mpsc::channel(capacity);
    let handle = tokio::spawn(run(rx, clickhouse, batch_size, flush_interval, shutdown));
    (tx, handle)
}

async fn run(
    mut rx: mpsc::Receiver<ChRecord>,
    clickhouse: ClickhouseClient,
    batch_size: usize,
    flush_interval: Duration,
    shutdown: ShutdownState,
) {
    let mut buffer: Vec<ChRecord> = Vec::with_capacity(batch_size);
    let mut ticker = tokio::time::interval(flush_interval);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

    tracing::info!(batch_size, "ingestion worker started");

    loop {
        tokio::select! {
            maybe = rx.recv() => match maybe {
                Some(record) => {
                    buffer.push(record);
                    if buffer.len() >= batch_size {
                        flush(&clickhouse, &mut buffer).await;
                    }
                }
                None => break, // all senders dropped
            },
            _ = ticker.tick() => {
                if !buffer.is_empty() {
                    flush(&clickhouse, &mut buffer).await;
                }
            }
            _ = shutdown.wait() => break,
        }
    }

    // Drain anything still queued so a graceful shutdown does not lose buffered
    // events. (A crash can still drop the in-memory buffer; durable queueing is
    // the documented next hardening step.)
    while let Ok(record) = rx.try_recv() {
        buffer.push(record);
    }
    if !buffer.is_empty() {
        flush(&clickhouse, &mut buffer).await;
    }
    tracing::info!("ingestion worker stopped");
}

async fn flush(clickhouse: &ClickhouseClient, buffer: &mut Vec<ChRecord>) {
    let mut traces = Vec::new();
    let mut observations = Vec::new();

    for record in buffer.drain(..) {
        match record.table {
            "traces" => traces.push(record.row),
            "observations" => observations.push(record.row),
            other => tracing::warn!(table = other, "unknown ingestion table"),
        }
    }

    if let Err(e) = clickhouse.insert("traces", &traces).await {
        tracing::error!(error = %e, count = traces.len(), "failed to flush traces");
    }
    if let Err(e) = clickhouse.insert("observations", &observations).await {
        tracing::error!(error = %e, count = observations.len(), "failed to flush observations");
    }
}
