//! Sobre NDJSON con el que un nodo contesta un [`crate::cluster::MensajeControl`].

use crate::persistencia::RegistroWalEvento;
use serde::{Deserialize, Serialize};

/// Respuesta por el puerto de control, discriminada por `control`.
///
/// - `Eleccion`, `Coordinador`, `Heartbeat` y `SyncWal` exitosos se contestan con `Ack`.
/// - `PedirSync` se contesta con `RegistrosSync` (un lote acotado de registros faltantes).
/// - Un fallo al aplicar `SyncWal` o leer el WAL devuelve `Error` para que el Líder no lo
///   cuente como ACK válido de quórum.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "control")]
pub enum RespuestaControl {
    /// Confirmación de recepción/aplicación de un mensaje de control o replicación.
    Ack,
    /// Lote de registros WAL enviados por el Líder durante el catch-up de un Follower.
    RegistrosSync {
        /// Registros faltantes ordenados por `(evento_id, seq)`.
        registros: Vec<RegistroWalEvento>,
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
    fn registros_sync_y_error_conservan_sus_campos() {
        let vacio = RespuestaControl::RegistrosSync {
            registros: Vec::new(),
        };
        assert_eq!(ida_y_vuelta(&vacio), vacio);

        let err = RespuestaControl::Error {
            mensaje: String::from("disco lleno"),
        };
        assert_eq!(ida_y_vuelta(&err), err);
    }
}
