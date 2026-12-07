//! Contrato de replicación semi-sincrónica del WAL entre el líder y las réplicas.

use crate::persistencia::error_persistencia::ErrorPersistencia;
use crate::persistencia::registro_wal_evento::RegistroWalEvento;

/// Canal de replicación de registros WAL hacia las réplicas del cluster o del shard.
///
/// [`MotorConWal`](crate::persistencia::MotorConWal) invoca [`replicar_con_commit`](Self::replicar_con_commit)
/// fuera de todo lock de dominio luego de que [`EscritorWal`](crate::persistencia::EscritorWal)
/// persistió el registro en disco.
pub trait ReplicadorWal: Send + Sync {
    /// Replica `registro` hacia las réplicas y espera el quórum del grupo.
    fn replicar(&self, registro: &RegistroWalEvento) -> Result<(), ErrorPersistencia>;

    /// Replica `registro` anunciando el `commit_seq` ya comprometido por el líder.
    ///
    /// Por defecto delega en [`replicar`](Self::replicar) para compatibilidad con mocks simples.
    fn replicar_con_commit(
        &self,
        registro: &RegistroWalEvento,
        _commit_seq: u64,
    ) -> Result<(), ErrorPersistencia> {
        self.replicar(registro)
    }

    /// Replica `registro` preservando el orden estricto del `turno` monotónico asignado por
    /// [`EscritorWal`](crate::persistencia::EscritorWal) para ese `evento_id`.
    ///
    /// Por defecto delega en [`replicar_con_commit`](Self::replicar_con_commit).
    fn replicar_con_orden(
        &self,
        registro: &RegistroWalEvento,
        commit_seq: u64,
        _turno: u64,
    ) -> Result<(), ErrorPersistencia> {
        self.replicar_con_commit(registro, commit_seq)
    }

    /// Propaga en segundo plano el avance de `commit_seq` a las réplicas tras alcanzar quórum,
    /// para que apliquen en RAM incluso si no llega inmediatamente otra escritura.
    fn anunciar_commit(&self, _evento_id: u32, _epoca: u64, _commit_seq: u64) {}
}
