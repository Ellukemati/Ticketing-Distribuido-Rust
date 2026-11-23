//! Contrato de replicación semi-sincrónica del WAL entre el Líder y los Followers.

use crate::persistencia::error_persistencia::ErrorPersistencia;
use crate::persistencia::registro_wal_evento::RegistroWalEvento;

/// Canal de replicación de registros WAL hacia las réplicas del cluster.
///
/// El Integrante A (cluster) implementa este trait sobre el socket de replicación para hacer
/// broadcast de `SyncWal` y esperar el `ACK` de al menos 1 réplica con timeout acotado.
/// [`MotorConWal`](crate::persistencia::MotorConWal) lo invoca inmediatamente después de
/// persistir el registro en el WAL local del Líder.
pub trait ReplicadorWal: Send + Sync {
    /// Replica `registro` hacia las réplicas y espera el quórum (al menos 1 ACK).
    ///
    /// Si ninguna réplica confirma dentro del timeout, devuelve un error para que el Líder
    /// aborte la operación y proteja la consistencia del cluster.
    fn replicar(&self, registro: &RegistroWalEvento) -> Result<(), ErrorPersistencia>;
}
