//! Sobre NDJSON con el que un nodo contesta un [`crate::cluster::MensajeControl`].

use crate::dominio::ResumenEvento;
use crate::persistencia::RegistroWalEvento;
use serde::{Deserialize, Serialize};

/// Respuesta por el puerto de control, discriminada por `control`.
///
/// - `Eleccion`, `Coordinador`, `Heartbeat`, `SyncWal` y `AvanzarCommit` exitosos se contestan con `Ack`.
/// - `PedirSync` se contesta con `RegistrosSync` o `Divergencia`.
/// - `PedirResumen` se contesta con `ResumenesEventos`.
/// - Un fallo al aplicar `SyncWal` o leer el WAL devuelve `Error`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "control")]
pub enum RespuestaControl {
    /// Confirmación de recepción/aplicación de un mensaje de control o replicación.
    Ack,
    /// Lote de registros WAL enviados por el líder durante el catch-up de una réplica.
    RegistrosSync {
        /// Registros faltantes ordenados por `(evento_id, seq)`.
        registros: Vec<RegistroWalEvento>,
        /// Mapa `(evento_id, commit_seq)` del emisor para avanzar commits ya persistidos.
        #[serde(default)]
        commits: Vec<(u32, u64)>,
    },
    /// Señal de divergencia de sufijo no comprometido: la réplica debe truncar `evento_id` hasta
    /// `commit_seq`, reconstruir ese evento en RAM y volver a pedir sync.
    Divergencia {
        /// Evento cuyo WAL divergió respecto al líder.
        evento_id: u32,
        /// Prefijo común seguro hasta el cual truncar.
        commit_seq: u64,
    },
    /// Resúmenes de disponibilidad devueltos por un líder ante `PedirResumen`.
    ResumenesEventos {
        /// Fotos consistentes de los eventos solicitados que este nodo sirve.
        resumenes: Vec<ResumenEvento>,
    },
    /// Fallo al procesar una operación de replicación o sincronización.
    Error {
        /// Descripción del motivo del error.
        mensaje: String,
    },
}

impl RespuestaControl {
    /// Serializa la respuesta como una línea NDJSON terminada en `\n`.
    pub fn a_linea_ndjson(&self) -> serde_json::Result<String> {
        let mut linea = serde_json::to_string(self)?;
        linea.push('\n');
        Ok(linea)
    }

    /// Deserializa una respuesta desde una línea NDJSON, ignorando el salto de línea final.
    pub fn desde_linea_ndjson(linea: &str) -> serde_json::Result<Self> {
        serde_json::from_str(linea.trim_end())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ida_y_vuelta(respuesta: &RespuestaControl) -> RespuestaControl {
        let linea = respuesta.a_linea_ndjson().unwrap();
        assert!(linea.ends_with('\n'));
        assert_eq!(linea.matches('\n').count(), 1);
        RespuestaControl::desde_linea_ndjson(&linea).unwrap()
    }

    #[test]
    fn ack_se_serializa_solo_con_la_etiqueta() {
        let linea = RespuestaControl::Ack.a_linea_ndjson().unwrap();
        assert_eq!(linea, "{\"control\":\"Ack\"}\n");
        assert_eq!(ida_y_vuelta(&RespuestaControl::Ack), RespuestaControl::Ack);
    }

    #[test]
    fn registros_sync_divergencia_y_error_conservan_sus_campos() {
        let vacio = RespuestaControl::RegistrosSync {
            registros: Vec::new(),
            commits: Vec::new(),
        };
        assert_eq!(ida_y_vuelta(&vacio), vacio);

        let div = RespuestaControl::Divergencia {
            evento_id: 3,
            commit_seq: 12,
        };
        assert_eq!(ida_y_vuelta(&div), div);

        let err = RespuestaControl::Error {
            mensaje: String::from("disco lleno"),
        };
        assert_eq!(ida_y_vuelta(&err), err);
    }
}
