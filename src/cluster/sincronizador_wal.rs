//! Sincronización inicial (catch-up) de un Follower contra el Líder del cluster.

use crate::cluster::aplicador_wal::AplicadorWal;
use crate::cluster::conexion_control::enviar_y_leer_respuesta;
use crate::cluster::mensaje_control::MensajeControl;
use crate::cluster::respuesta_control::RespuestaControl;
use crate::constantes::MAX_RONDAS_SYNC_INICIAL;
use std::time::Duration;

/// Pide al Líder los registros WAL faltantes en lotes acotados y los aplica localmente.
///
/// Pensado para ejecutarse cuando un nodo se levanta o descubre un nuevo Líder, siempre en un
/// hilo aparte fuera del actor [`NodoControl`](crate::cluster::NodoControl) para no bloquear
/// las elecciones ni los heartbeats.
pub struct SincronizadorWal;

impl SincronizadorWal {
    /// Sincroniza el WAL y la RAM del nodo local contra el Líder en `direccion_lider`.
    ///
    /// Devuelve la cantidad total de registros aplicados en esta sincronización.
    pub fn sincronizar_con_lider(
        direccion_lider: &str,
        aplicador: &dyn AplicadorWal,
        timeout: Duration,
    ) -> Result<usize, String> {
        let mut total_aplicados = 0usize;

        for _ in 0..MAX_RONDAS_SYNC_INICIAL {
            let progreso: Vec<(u32, u64)> = aplicador.progreso_local()?.into_iter().collect();
            let linea = MensajeControl::PedirSync { progreso }
                .a_linea_ndjson()
                .map_err(|e| format!("No se pudo serializar PedirSync: {e}"))?;

            let respuesta = enviar_y_leer_respuesta(direccion_lider, &linea, timeout, timeout)
                .map_err(|e| format!("Error pidiendo sync al líder {direccion_lider}: {e}"))?;

            match respuesta {
                RespuestaControl::RegistrosSync { registros } => {
                    if registros.is_empty() {
                        return Ok(total_aplicados);
                    }
                    let lote = registros.len();
                    for registro in &registros {
                        aplicador.aplicar_sync(registro)?;
                        total_aplicados += 1;
                    }
                    if lote == 0 {
                        return Ok(total_aplicados);
                    }
                }
                RespuestaControl::Error { mensaje } => {
                    return Err(format!("El líder rechazó PedirSync: {mensaje}"));
                }
                RespuestaControl::Ack => {
                    return Err(String::from(
                        "El líder respondió Ack inesperado ante PedirSync",
                    ));
                }
            }
        }

        Err(format!(
            "Catch-up incompleto tras {MAX_RONDAS_SYNC_INICIAL} rondas ({total_aplicados} registros aplicados)"
        ))
    }

    /// Consulta a cada par vivo sus registros faltantes respecto al progreso local y los aplica.
    ///
    /// Pensado para ejecutarse cuando un nodo asume como nuevo Líder en un esquema Sharded WAL
    /// multi-evento: si otro Follower tenía registros más recientes de algún evento puntual, el
    /// nuevo Líder los incorpora de forma idempotente. Los pares caídos o inalcanzables se
    /// ignoran para no frenar el failover.
    pub fn sincronizar_con_pares(
        direcciones_pares: &[String],
        aplicador: &dyn AplicadorWal,
        timeout: Duration,
    ) -> usize {
        let mut total_aplicados = 0usize;
        for direccion in direcciones_pares {
            if let Ok(n) = Self::sincronizar_con_lider(direccion, aplicador, timeout) {
                total_aplicados += n;
            }
        }
        total_aplicados
    }
}
