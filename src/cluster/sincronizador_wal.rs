//! Sincronización (catch-up), resolución de divergencias y consulta de resúmenes.

use crate::cluster::aplicador_wal::AplicadorWal;
use crate::cluster::conexion_control::enviar_y_leer_respuesta;
use crate::cluster::mensaje_control::MensajeControl;
use crate::cluster::respuesta_control::RespuestaControl;
use crate::constantes::MAX_RONDAS_SYNC_INICIAL;
use crate::dominio::ResumenEvento;
use std::time::Duration;

/// Pide al líder los registros WAL faltantes en lotes acotados, resuelve divergencias de
/// sufijo no comprometido y consulta resúmenes de eventos remotos (`PedirResumen`).
pub struct SincronizadorWal;

impl SincronizadorWal {
    /// Sincroniza el WAL y la RAM del nodo local contra el líder en `direccion_lider`.
    ///
    /// Envía `(ultimo_seq, ultima_epoca)` por evento y el filtro de eventos locales.
    /// Si el líder responde [`RespuestaControl::Divergencia`], trunca y reconstruye solo ese
    /// evento y reintenta en la siguiente ronda.
    pub fn sincronizar_con_lider(
        direccion_lider: &str,
        aplicador: &dyn AplicadorWal,
        timeout: Duration,
    ) -> Result<usize, String> {
        let mut total_aplicados = 0usize;

        for _ in 0..MAX_RONDAS_SYNC_INICIAL {
            let mapa_epocas = aplicador.progreso_local_con_epoca()?;
            let mut progreso = Vec::with_capacity(mapa_epocas.len());
            let mut epocas = Vec::with_capacity(mapa_epocas.len());
            for (evento_id, (seq, epoca)) in mapa_epocas {
                progreso.push((evento_id, seq));
                epocas.push((evento_id, epoca));
            }
            let eventos_filtro = aplicador.eventos_filtrados();

            let linea = MensajeControl::PedirSync {
                progreso,
                epocas,
                eventos_filtro: eventos_filtro.clone(),
            }
            .a_linea_ndjson()
            .map_err(|e| format!("No se pudo serializar PedirSync: {e}"))?;

            let respuesta = enviar_y_leer_respuesta(direccion_lider, &linea, timeout, timeout)
                .map_err(|e| format!("Error pidiendo sync al líder {direccion_lider}: {e}"))?;

            match respuesta {
                RespuestaControl::RegistrosSync { registros, commits } => {
                    for registro in &registros {
                        if let Some(ref filtro) = eventos_filtro {
                            if !filtro.contains(&registro.evento_id) {
                                continue;
                            }
                        }
                        // En catch-up solo persistimos hasta que el mapa `commits` confirme
                        // qué registros están efectivamente comprometidos.
                        aplicador.aplicar_catchup_con_commit(registro, 0)?;
                        total_aplicados += 1;
                    }
                    for (evento_id, commit_seq) in commits {
                        if let Some(ref filtro) = eventos_filtro {
                            if !filtro.contains(&evento_id) {
                                continue;
                            }
                        }
                        if commit_seq > 0 {
                            aplicador.avanzar_commit(evento_id, 0, commit_seq)?;
                        }
                    }
                    if registros.is_empty() {
                        return Ok(total_aplicados);
                    }
                }
                RespuestaControl::Divergencia {
                    evento_id,
                    commit_seq,
                } => {
                    aplicador.resolver_divergencia(evento_id, commit_seq)?;
                }
                RespuestaControl::Error { mensaje } => {
                    return Err(format!("El líder rechazó PedirSync: {mensaje}"));
                }
                RespuestaControl::Ack | RespuestaControl::ResumenesEventos { .. } => {
                    return Err(String::from(
                        "El líder respondió un mensaje inesperado ante PedirSync",
                    ));
                }
            }
        }

        Err(format!(
            "Catch-up incompleto tras {MAX_RONDAS_SYNC_INICIAL} rondas ({total_aplicados} registros aplicados)"
        ))
    }

    /// Consulta a cada par vivo sus registros faltantes respecto al progreso local y los aplica.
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

    /// Solicita al líder en `direccion` el resumen de disponibilidad de `eventos` en `ahora`
    /// (scatter-gather para `ListarEventos` y `ConsultarAnalytics` en modo sharding).
    pub fn pedir_resumenes(
        direccion: &str,
        eventos: Vec<u32>,
        ahora: u64,
        timeout: Duration,
    ) -> Result<Vec<ResumenEvento>, String> {
        if eventos.is_empty() {
            return Ok(Vec::new());
        }
        let linea = MensajeControl::PedirResumen { eventos, ahora }
            .a_linea_ndjson()
            .map_err(|e| format!("No se pudo serializar PedirResumen: {e}"))?;
        let respuesta = enviar_y_leer_respuesta(direccion, &linea, timeout, timeout)
            .map_err(|e| format!("Error pidiendo resúmenes a {direccion}: {e}"))?;
        match respuesta {
            RespuestaControl::ResumenesEventos { resumenes } => Ok(resumenes),
            RespuestaControl::Error { mensaje } => Err(format!(
                "El líder del shard rechazó PedirResumen: {mensaje}"
            )),
            otro => Err(format!(
                "Respuesta inesperada ante PedirResumen desde {direccion}: {otro:?}"
            )),
        }
    }
}
