//! Contrato que conecta el servidor de control del cluster con el WAL y motor local.

use crate::dominio::ResumenEvento;
use crate::persistencia::RegistroWalEvento;
use std::collections::HashMap;

/// Interfaz que implementa el nodo para aplicar registros replicados, servir catch-up,
/// resolver divergencias y responder consultas de resumen de shards.
pub trait AplicadorWal: Send + Sync {
    /// Persiste en el WAL local y aplica en RAM un registro recibido del líder (`SyncWal`).
    fn aplicar_sync(&self, registro: &RegistroWalEvento) -> Result<(), String>;

    /// Persiste en el WAL local un registro replicado con fencing por época y aplica en
    /// RAM únicamente hasta `commit_seq`.
    fn aplicar_sync_con_commit(
        &self,
        registro: &RegistroWalEvento,
        _commit_seq: u64,
    ) -> Result<(), String> {
        self.aplicar_sync(registro)
    }

    /// Persiste un registro histórico recibido por *catch-up* (`PedirSync`), aceptando registros
    /// con `registro.epoca <= epoca_maxima` y aplicando en RAM solo hasta `commit_seq`.
    fn aplicar_catchup_con_commit(
        &self,
        registro: &RegistroWalEvento,
        commit_seq: u64,
    ) -> Result<(), String> {
        self.aplicar_sync_con_commit(registro, commit_seq)
    }

    /// Persiste un lote contiguo de registros recibidos por `SyncWalLote` en una sola operación
    /// durable y aplica en RAM únicamente hasta `commit_seq`.
    fn aplicar_lote_sync_con_commit(
        &self,
        registros: &[RegistroWalEvento],
        commit_seq: u64,
    ) -> Result<(), String> {
        for registro in registros {
            self.aplicar_sync_con_commit(registro, commit_seq)?;
        }
        Ok(())
    }

    /// Avanza el `commit_seq` de `evento_id` y aplica en RAM los registros recién comprometidos.
    fn avanzar_commit(&self, _evento_id: u32, _epoca: u64, _commit_seq: u64) -> Result<(), String> {
        Ok(())
    }

    /// Devuelve un lote acotado de registros locales posteriores a `progreso` para `PedirSync`.
    fn registros_faltantes(
        &self,
        progreso: &HashMap<u32, u64>,
    ) -> Result<Vec<RegistroWalEvento>, String>;

    /// Igual que [`registros_faltantes`](Self::registros_faltantes), filtrando por los eventos
    /// de interés de la réplica solicitante.
    fn registros_faltantes_filtrados(
        &self,
        progreso: &HashMap<u32, u64>,
        _eventos_filtro: Option<&[u32]>,
    ) -> Result<Vec<RegistroWalEvento>, String> {
        self.registros_faltantes(progreso)
    }

    /// Devuelve el mapa `{ evento_id -> ultimo_seq }` actualmente persistido en disco.
    fn progreso_local(&self) -> Result<HashMap<u32, u64>, String>;

    /// Devuelve el mapa `{ evento_id -> (ultimo_seq, ultima_epoca) }` para detectar divergencia.
    fn progreso_local_con_epoca(&self) -> Result<HashMap<u32, (u64, u64)>, String> {
        Ok(self
            .progreso_local()?
            .into_iter()
            .map(|(ev, seq)| (ev, (seq, 0)))
            .collect())
    }

    /// Devuelve `(evento_id, commit_seq)` conocidos localmente para propagarlos en `RegistrosSync`.
    fn commits_locales(&self) -> Vec<(u32, u64)> {
        Vec::new()
    }

    /// Subconjunto de eventos que este nodo replica (para filtrar `PedirSync` en modo sharding).
    fn eventos_filtrados(&self) -> Option<Vec<u32>> {
        None
    }

    /// Verifica si el progreso remoto `(progreso, epocas)` diverge de algún evento local.
    ///
    /// Si detecta divergencia, devuelve `Ok(Some((evento_id, prefijo_comun)))`.
    fn detectar_divergencia(
        &self,
        _progreso: &HashMap<u32, u64>,
        _epocas: &HashMap<u32, u64>,
    ) -> Result<Option<(u32, u64)>, String> {
        Ok(None)
    }

    /// Trunca el WAL de `evento_id` hasta `hasta_seq` y reconstruye solo ese evento en RAM.
    fn resolver_divergencia(&self, _evento_id: u32, _hasta_seq: u64) -> Result<(), String> {
        Ok(())
    }

    /// Devuelve el resumen de disponibilidad de los eventos solicitados que este nodo sirve.
    fn resumenes_eventos(
        &self,
        _eventos: &[u32],
        _ahora: u64,
    ) -> Result<Vec<ResumenEvento>, String> {
        Ok(Vec::new())
    }
}
