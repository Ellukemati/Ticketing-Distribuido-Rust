//! Mensaje Protobuf para la respuesta de sugerencia de asientos.

use prost::Message;

/// Estructura de carga binaria compatible con Protocol Buffers para `SugerirResponse`.
#[derive(Clone, PartialEq, Eq, Message)]
pub struct SugerirResponseProto {
    /// Identificador del evento (Tag 1).
    #[prost(uint32, tag = "1")]
    pub evento_id: u32,
    /// Vector de asientos sugeridos (Tag 2).
    #[prost(uint32, repeated, tag = "2")]
    pub asientos_sugeridos: Vec<u32>,
}

impl SugerirResponseProto {
    /// Construye una nueva instancia de la respuesta Protobuf.
    pub fn nuevo(evento_id: u32, asientos_sugeridos: Vec<u32>) -> Self {
        Self {
            evento_id,
            asientos_sugeridos,
        }
    }
}
