//! Rust-owned, single-flight client operations for single-threaded consumers.

use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::{Mutex, OwnedSemaphorePermit, oneshot};

use crate::FacadeError;

/// The result of a completed client operation.
#[derive(Debug, Clone, uniffi::Enum)]
pub enum OperationResult {
    /// A CONNECT completed successfully.
    Connected {
        session_present: bool,
        reason_code: u8,
    },
    /// A SUBSCRIBE completed; MQTT reason codes can indicate denial.
    Subscribed { reason_code: u8 },
    /// A PUBLISH completed, including the QoS handshake where applicable.
    Published,
    /// An UNSUBSCRIBE completed according to the underlying client, which
    /// currently does not expose MQTT 5 UNSUBACK reason codes.
    Unsubscribed,
}

/// A one-shot, nonblocking result receiver. Dropping it does not cancel work.
#[derive(Debug, uniffi::Object)]
pub struct ClientOperation {
    receiver: Mutex<Option<oneshot::Receiver<Result<OperationResult, FacadeError>>>>,
}

impl ClientOperation {
    pub(crate) fn spawn<F>(permit: OwnedSemaphorePermit, future: F) -> Arc<Self>
    where
        F: Future<Output = Result<OperationResult, FacadeError>> + Send + 'static,
    {
        let (sender, receiver) = oneshot::channel();
        tokio::spawn(async move {
            let result = future.await;
            // Make the single-flight slot available before reporting completion.
            drop(permit);
            let _ = sender.send(result);
        });
        Arc::new(Self {
            receiver: Mutex::new(Some(receiver)),
        })
    }
}

#[uniffi::export(async_runtime = "tokio")]
impl ClientOperation {
    /// Return None while pending, or consume the single completed result.
    /// A second poll after completion, or an unexpectedly terminated task,
    /// returns an error. This method never waits for the MQTT operation.
    pub fn poll(&self) -> Result<Option<OperationResult>, FacadeError> {
        let mut slot = self.receiver.try_lock().map_err(|_| {
            FacadeError::Client("another operation result consumer is waiting".into())
        })?;
        let Some(receiver) = slot.as_mut() else {
            return Err(FacadeError::Client(
                "operation result already consumed".into(),
            ));
        };
        match receiver.try_recv() {
            Ok(result) => {
                *slot = None;
                result.map(Some)
            }
            Err(oneshot::error::TryRecvError::Empty) => Ok(None),
            Err(oneshot::error::TryRecvError::Closed) => {
                *slot = None;
                Err(FacadeError::Client(
                    "operation task ended without a result".into(),
                ))
            }
        }
    }

    /// Wait at most `timeout_ms` for completion. A timeout does not consume
    /// the result or cancel the operation. Only one result consumer at a time
    /// may call `wait` or `poll` on a handle.
    pub async fn wait(&self, timeout_ms: u32) -> Result<Option<OperationResult>, FacadeError> {
        let mut slot = self.receiver.try_lock().map_err(|_| {
            FacadeError::Client("another operation result consumer is waiting".into())
        })?;
        let Some(receiver) = slot.as_mut() else {
            return Err(FacadeError::Client(
                "operation result already consumed".into(),
            ));
        };
        match tokio::time::timeout(Duration::from_millis(u64::from(timeout_ms)), receiver).await {
            Err(_) => Ok(None),
            Ok(Ok(result)) => {
                *slot = None;
                result.map(Some)
            }
            Ok(Err(_)) => {
                *slot = None;
                Err(FacadeError::Client(
                    "operation task ended without a result".into(),
                ))
            }
        }
    }
}
