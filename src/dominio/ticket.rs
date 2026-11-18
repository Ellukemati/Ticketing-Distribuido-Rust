//! Representación de un boleto o ticket digital emitido.

use crate::dominio::PedidoId;
use serde::{Deserialize, Serialize};

/// Boleto emitido tras una compra exitosa para validación en molinetes.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Ticket {
    /// Identificador único del ticket (ej. QR o UUID).
    pub ticket_id: String,
    /// Identificador del evento asociado.
    pub evento_id: u32,
    /// Identificador del asiento adquirido.
    pub asiento_id: u32,
    /// Pedido de compra que originó el ticket.
    pub pedido_id: PedidoId,
    /// Marca si el ticket ya fue utilizado para ingresar al estadio.
    pub usado: bool,
}

impl Ticket {
    /// Construye una nueva entrada válida y sin usar.
    pub fn nuevo(
        ticket_id: impl Into<String>,
        evento_id: u32,
        asiento_id: u32,
        pedido_id: PedidoId,
    ) -> Self {
        Self {
            ticket_id: ticket_id.into(),
            evento_id,
            asiento_id,
            pedido_id,
            usado: false,
        }
    }

    /// Emite el ticket de un asiento comprado, derivando su id de `(evento, asiento, pedido)`.
    ///
    /// El id es determinista (`EV{evento}-S{asiento}-P{pedido}`): emitir dos veces
    /// el ticket del mismo asiento y pedido produce el mismo id, lo que permite
    /// confirmar un pedido de forma idempotente.
    pub fn emitir(evento_id: u32, asiento_id: u32, pedido_id: PedidoId) -> Self {
        Self::nuevo(
            format!("EV{}-S{}-P{}", evento_id, asiento_id, pedido_id),
            evento_id,
            asiento_id,
            pedido_id,
        )
    }
}
