//! Trabajo encolado hacia el worker persistente de un par del cluster.

use crate::cluster::tipo_trabajo_replicacion::TipoTrabajoReplicacion;
use std::sync::mpsc;
use std::time::{Duration, Instant};

/// Solicitud interna de envío de un mensaje de replicación al worker dedicado de un Follower.
pub(crate) struct TrabajoReplicacion {
    /// Operación a enviar (`SyncWal` agrupable en lote o `AvanzarCommit` coalesceable).
    pub(crate) tipo: TipoTrabajoReplicacion,
    /// Canal opcional donde el worker informa si el par confirmó con `Ack`.
    pub(crate) respuesta: Option<mpsc::Sender<bool>>,
    /// Timeout máximo para envío, reconexión y lectura de respuesta.
    pub(crate) timeout: Duration,
    /// Instante límite del llamador: si ya venció al desencolar, el worker lo descarta.
    pub(crate) limite: Instant,
}
