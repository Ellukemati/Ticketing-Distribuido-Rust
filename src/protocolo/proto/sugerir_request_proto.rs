//! Mensaje Protobuf para la solicitud de sugerencia de asientos.

use prost::Message;

/// Estructura de carga binaria compatible con Protocol Buffers para `SugerirRequest`.
#[derive(Clone, PartialEq, Eq, Message)]
pub struct SugerirRequestProto {
    /// Identificador del evento (Tag 1).
    #[prost(uint32, tag = "1")]
    pub evento_id: u32,
    /// Cantidad de asientos contiguos solicitados (Tag 2).
    #[prost(uint32, tag = "2")]
    pub cantidad: u32,
}

impl SugerirRequestProto {
    /// Construye una nueva instancia del mensaje Protobuf.
    pub fn nuevo(evento_id: u32, cantidad: u32) -> Self {
        Self {
            evento_id,
            cantidad,
        }
    }
}
