//! Payload de un trabajo encolado hacia el worker persistente de un par del cluster.

use crate::persistencia::RegistroWalEvento;

/// Operación que el worker dedicado de un Follower debe enviar por TCP.
#[derive(Clone)]
pub(crate) enum TipoTrabajoReplicacion {
    /// Replicación de un registro WAL (agrupable en `SyncWalLote` con registros contiguos
    /// del mismo evento).
    SyncWal {
        /// Registro a persistir en la réplica.
        registro: RegistroWalEvento,
        /// Último `commit_seq` conocido por el líder del shard.
        commit_seq: u64,
    },
    /// Anuncio de avance de `commit_seq` (coalesceable por evento).
    AvanzarCommit {
        /// Evento cuyo `commit_seq` avanzó.
        evento_id: u32,
        /// Época del líder emisor.
        epoca: u64,
        /// Nuevo `commit_seq` comprometido.
        commit_seq: u64,
    },
}
