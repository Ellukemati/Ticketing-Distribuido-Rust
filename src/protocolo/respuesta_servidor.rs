//! Sobre NDJSON que identifica el tipo de respuesta emitida por el nodo backend.

use crate::protocolo::ingreso_response_json::IngresoResponseJson;
use crate::protocolo::reservar_response_json::ReservarResponseJson;
use crate::protocolo::sugerir_response_json::SugerirResponseJson;
use serde::{Deserialize, Serialize};

/// Respuesta del nodo backend a una [`crate::protocolo::SolicitudCliente`], discriminada por `tipo`.
///
/// Los campos del mensaje interno viajan al mismo nivel que `tipo`, por ejemplo:
/// `{"tipo":"AsientosSugeridos","evento_id":1,"asientos_sugeridos":[1,2,3]}`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "tipo")]
pub enum RespuestaServidor {
    /// Resultado de una petición `SugerirAsientos`.
    AsientosSugeridos(SugerirResponseJson),
    /// Resultado de una petición `ReservarAsientos`.
    ResultadoReserva(ReservarResponseJson),
    /// Resultado de una petición `ValidarIngreso`.
    ResultadoIngreso(IngresoResponseJson),
    /// La petición no pudo procesarse (JSON inválido, evento inexistente, etc.).
    Error {
        /// Descripción del problema.
        mensaje: String,
    },
}

impl RespuestaServidor {
    /// Construye una respuesta de error con el mensaje indicado.
    pub fn error(mensaje: impl Into<String>) -> Self {
        Self::Error {
            mensaje: mensaje.into(),
        }
    }
}
