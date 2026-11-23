//! Contrato que conecta el servidor de control del cluster con el WAL y motor local.

use crate::persistencia::RegistroWalEvento;
use std::collections::HashMap;

/// Interfaz que implementa el nodo para aplicar registros replicados y servir catch-up.
///
/// Desacopla [`ServidorControl`](crate::cluster::ServidorControl) y
/// [`SincronizadorWal`](crate::cluster::SincronizadorWal) de la implementación concreta del motor.
pub trait AplicadorWal: Send + Sync {
    /// Persiste en el WAL local y aplica en RAM un registro recibido del Líder (`SyncWal`).
    fn aplicar_sync(&self, registro: &RegistroWalEvento) -> Result<(), String>;

    /// Devuelve un lote acotado de registros locales posteriores a `progreso` para `PedirSync`.
    fn registros_faltantes(
        &self,
        progreso: &HashMap<u32, u64>,
    ) -> Result<Vec<RegistroWalEvento>, String>;

    /// Devuelve el mapa `{ evento_id -> ultimo_seq }` actualmente persistido en disco.
    fn progreso_local(&self) -> Result<HashMap<u32, u64>, String>;
}
