use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use tokio::sync::Notify;

/// Tracks SIGTERM/SIGINT receipt so the readiness probe can start failing as
/// soon as the process begins draining, mirroring the TS isSigtermReceived().
#[derive(Clone, Default)]
pub struct ShutdownState {
    sigterm_received: Arc<AtomicBool>,
    notify: Arc<Notify>,
}

impl ShutdownState {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn is_sigterm_received(&self) -> bool {
        self.sigterm_received.load(Ordering::SeqCst)
    }

    fn trigger(&self) {
        self.sigterm_received.store(true, Ordering::SeqCst);
        self.notify.notify_waiters();
    }

    /// Resolves once SIGTERM or SIGINT (Ctrl-C) has been received. Used both as
    /// the axum graceful-shutdown signal and to flush the ingestion worker.
    pub async fn wait_for_signal(self) {
        #[cfg(unix)]
        {
            use tokio::signal::unix::{signal, SignalKind};
            let mut term = signal(SignalKind::terminate()).expect("install SIGTERM handler");
            let mut int = signal(SignalKind::interrupt()).expect("install SIGINT handler");
            tokio::select! {
                _ = term.recv() => tracing::info!("received SIGTERM"),
                _ = int.recv() => tracing::info!("received SIGINT"),
            }
        }
        #[cfg(not(unix))]
        {
            let _ = tokio::signal::ctrl_c().await;
            tracing::info!("received Ctrl-C");
        }
        self.trigger();
    }

    /// Resolves when shutdown has been triggered (for background tasks).
    pub async fn wait(&self) {
        if self.is_sigterm_received() {
            return;
        }
        self.notify.notified().await;
    }
}
