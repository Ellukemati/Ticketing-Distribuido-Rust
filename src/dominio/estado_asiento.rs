//! Representación del estado de ciclo de vida de un asiento.

use crate::dominio::PedidoId;
use serde::{Deserialize, Serialize};

/// Estados posibles de un asiento.
///
/// Transiciones válidas: `Libre` → `Reservado` → `Vendido`, y
/// `Reservado` → `Libre` (liberación o vencimiento). `Vendido` es terminal.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum EstadoAsiento {
    /// Asiento disponible para sugerir o reservar.
    Libre,
    /// Asiento retenido a nombre de un pedido mientras se espera el pago.
    Reservado {
        /// Pedido que retiene el asiento.
        pedido: PedidoId,
        /// Instante (ms) a partir del cual la reserva se considera vencida.
        vence: u64,
    },
    /// Asiento vendido definitivamente.
    Vendido {
        /// Pedido que lo compró.
        pedido: PedidoId,
    },
}
