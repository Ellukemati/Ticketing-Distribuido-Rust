//! Trabajo encolado hacia el worker persistente de un par del cluster.

use std::sync::{mpsc, Arc};
use std::time::{Duration, Instant};

/// Solicitud interna de envío de un `SyncWal` al worker dedicado de un Follower.
pub(crate) struct TrabajoReplicacion {
    /// Línea NDJSON ya serializada (terminada en `\n`), compartida entre pares.
    pub(crate) linea: Arc<String>,
    /// Canal donde el worker informa si el par confirmó con `Ack`.
    pub(crate) respuesta: mpsc::Sender<bool>,
    /// Timeout máximo para envío, reconexión y lectura de respuesta.
    pub(crate) timeout: Duration,
    /// Instante límite del llamador: si ya venció al desencolar, el worker lo descarta.
    pub(crate) limite: Instant,
}
