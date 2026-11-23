//! Sobre NDJSON que identifica el tipo de petición enviada por un cliente al nodo backend.

use crate::protocolo::ingreso_request_json::IngresoRequestJson;
use crate::protocolo::reservar_request_json::ReservarRequestJson;
use crate::protocolo::sugerir_request_json::SugerirRequestJson;
use serde::{Deserialize, Serialize};

/// Petición de un cliente de venta o molinete, discriminada por el campo `tipo`.
///
/// Los campos del mensaje interno viajan al mismo nivel que `tipo`, por ejemplo:
/// `{"tipo":"SugerirAsientos","evento_id":1,"cantidad":3}`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "tipo")]
pub enum SolicitudCliente {
    /// Pedido de la cartelera: los eventos en oferta y sus asientos disponibles.
    ///
    /// No lleva campos: `{"tipo":"ListarEventos"}`.
    ListarEventos,
    /// Pedido del estado del nodo: quién es y a quién reconoce como líder.
    ///
    /// Lo contesta cualquier nodo, sin redirigir. No lleva campos: `{"tipo":"ConsultarEstado"}`.
    ConsultarEstado,
    /// Pedido de las métricas en vivo de ventas e ingresos de todos los eventos.
    ///
    /// No lleva campos: `{"tipo":"ConsultarAnalytics"}`.
    ConsultarAnalytics,
    /// Pedido de sugerencia de N asientos libres para un evento.
    SugerirAsientos(SugerirRequestJson),
    /// Pedido de reserva atómica de asientos específicos.
    ReservarAsientos(ReservarRequestJson),
    /// Validación de un ticket en un molinete de acceso.
    ValidarIngreso(IngresoRequestJson),
}
