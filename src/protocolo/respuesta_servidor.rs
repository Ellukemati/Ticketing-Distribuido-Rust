//! Sobre NDJSON que identifica el tipo de respuesta emitida por el nodo backend.

use crate::protocolo::analytics_response_json::AnalyticsResponseJson;
use crate::protocolo::ingreso_response_json::IngresoResponseJson;
use crate::protocolo::listar_eventos_response_json::ListarEventosResponseJson;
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
    /// Resultado de una petición `ConsultarAnalytics`.
    Analytics(AnalyticsResponseJson),
    /// Resultado de una petición `ListarEventos`.
    EventosListados(ListarEventosResponseJson),
    /// Resultado de una petición `SugerirAsientos`.
    AsientosSugeridos(SugerirResponseJson),
    /// Resultado de una petición `ReservarAsientos`.
    ResultadoReserva(ReservarResponseJson),
    /// Resultado de una petición `ValidarIngreso`.
    ResultadoIngreso(IngresoResponseJson),
    /// El nodo es una réplica y no atiende peticiones; el cliente debe reintentar contra el líder.
    NoSoyLider {
        /// Identificador del nodo líder actual.
        lider_id: u32,
        /// Dirección `host:puerto` donde el líder atiende clientes.
        direccion: String,
    },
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

    /// Construye una respuesta de rechazo indicando dónde se encuentra el líder.
    pub fn no_soy_lider(lider_id: u32, direccion: impl Into<String>) -> Self {
        Self::NoSoyLider {
            lider_id,
            direccion: direccion.into(),
        }
    }
}
