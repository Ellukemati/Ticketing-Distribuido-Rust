//! Mensaje Protobuf para la solicitud de validación de molinete.

use prost::Message;

/// Estructura de carga binaria compatible con Protocol Buffers para `IngresoRequest`.
#[derive(Clone, PartialEq, Eq, Message)]
pub struct IngresoRequestProto {
    /// Identificador del evento (Tag 1).
    #[prost(uint32, tag = "1")]
    pub evento_id: u32,
    /// Código del ticket presentado (Tag 2).
    #[prost(string, tag = "2")]
    pub ticket_id: String,
    /// Identificador numérico del molinete (Tag 3).
    #[prost(uint32, tag = "3")]
    pub molinete_id: u32,
}

impl IngresoRequestProto {
    /// Construye una nueva solicitud de validación en molinete.
    pub fn nuevo(evento_id: u32, ticket_id: impl Into<String>, molinete_id: u32) -> Self {
        Self {
            evento_id,
            ticket_id: ticket_id.into(),
            molinete_id,
        }
    }
}
