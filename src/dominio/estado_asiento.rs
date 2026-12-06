//! Representación del estado de ciclo de vida de un asiento.

use crate::dominio::PedidoId;
use serde::{Deserialize, Serialize};

/// Estados posibles de un asiento.
///
/// Incluye estados tentativos (`PendienteReserva`, `Confirmando`, `Liberando`) para desacoplar
/// la validación en memoria del I/O de disco y red (arquitectura: ningún lock de dominio
/// cruza una operación de I/O). Un asiento en estado tentativo no puede ser tocado por otra
/// operación hasta que la operación en vuelo se comprometa o se descarte.
///
/// Transiciones válidas:
/// - `Libre` → `PendienteReserva` → `Reservado` (o vuelta a `Libre` al descartar)
/// - `Reservado` → `Confirmando` → `Vendido` (o vuelta a `Reservado` al descartar)
/// - `Reservado` → `Liberando` → `Libre` (o vuelta a `Reservado` al descartar)
/// - Atajos directos sin WAL: `Libre` → `Reservado` → `Vendido` / `Libre`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum EstadoAsiento {
    /// Asiento disponible para sugerir o reservar.
    Libre,
    /// Asiento marcado tentativamente para `pedido` mientras su reserva se persiste y replica.
    PendienteReserva {
        /// Pedido que está intentando retener el asiento.
        pedido: PedidoId,
        /// Instante (ms) de vencimiento previsto una vez comprometida la reserva.
        vence: u64,
    },
    /// Asiento retenido a nombre de un pedido mientras se espera el pago.
    Reservado {
        /// Pedido que retiene el asiento.
        pedido: PedidoId,
        /// Instante (ms) a partir del cual la reserva se considera vencida.
        vence: u64,
    },
    /// Asiento cuya confirmación de venta está en curso en WAL/replicación (no desalojable).
    Confirmando {
        /// Pedido que está confirmando la compra.
        pedido: PedidoId,
    },
    /// Asiento cuya liberación está en curso en WAL/replicación.
    Liberando {
        /// Pedido cuya reserva se está liberando.
        pedido: PedidoId,
    },
    /// Asiento vendido definitivamente.
    Vendido {
        /// Pedido que lo compró.
        pedido: PedidoId,
    },
}
