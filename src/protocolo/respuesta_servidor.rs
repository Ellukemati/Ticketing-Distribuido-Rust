//! Sobre NDJSON que identifica el tipo de respuesta emitida por el nodo backend.

use crate::protocolo::analytics_response_json::AnalyticsResponseJson;
use crate::protocolo::estado_nodo_json::EstadoNodoJson;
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
    /// Resultado de una petición `ConsultarEstado`.
    EstadoNodo(EstadoNodoJson),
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
    /// El nodo no es el líder y no procesa peticiones; el cliente debe reintentar
    /// contra la dirección del líder.
    /// Ambos campos son `None` mientras hay una elección en curso: el cliente debe
    /// esperar y probar otro nodo.
    NoSoyLider {
        /// Identificador del líder o líder de shard conocido.
        lider_id: Option<u32>,
        /// Dirección `host:puerto` donde el líder o líder atiende clientes.
        direccion: Option<String>,
        /// Evento al que aplica la redirección en modo sharding por evento.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        evento_id: Option<u32>,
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

    /// Construye la redirección hacia el líder indicado, o sin destino si no se conoce.
    pub fn no_soy_lider(lider_id: Option<u32>, direccion: Option<String>) -> Self {
        Self::NoSoyLider {
            lider_id,
            direccion,
            evento_id: None,
        }
    }

    /// Construye la redirección hacia el líder de un `evento_id` específico.
    pub fn no_soy_lider_para_evento(
        lider_id: Option<u32>,
        direccion: Option<String>,
        evento_id: u32,
    ) -> Self {
        Self::NoSoyLider {
            lider_id,
            direccion,
            evento_id: Some(evento_id),
        }
    }
}
