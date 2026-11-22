//! Cómo terminó una compra completa.

use crate::dominio::ticket::Ticket;
use crate::dominio::PedidoId;

/// Resultado de [`OrquestadorCompra::comprar`](crate::compra::OrquestadorCompra::comprar)
/// cuando la reserva de los asientos se pudo hacer.
///
/// Si la reserva misma falla (asiento ocupado, evento inexistente), `comprar` devuelve
/// un error y no se cobra nada.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ResultadoCompra {
    /// Se cobró y se vendieron los asientos.
    Confirmada {
        /// Pedido de la compra.
        pedido: PedidoId,
        /// Un ticket por asiento comprado.
        tickets: Vec<Ticket>,
    },
    /// El pago fue rechazado. No se cobró nada y los asientos se liberaron.
    Rechazada {
        /// Motivo informado por el procesador de pagos.
        motivo: String,
    },
    /// No se sabe si el cobro se efectuó. La reserva sigue retenida, sin vender ni liberar.
    PagoIncierto {
        /// Pedido de la compra, para poder resolverlo después.
        pedido: PedidoId,
        /// Descripción de lo que falló.
        motivo: String,
    },
    /// Se cobró, pero no se pudo confirmar la venta (por ejemplo, la reserva se perdió).
    ///
    /// El cliente pagó sin recibir sus entradas: hay que revertir el cobro.
    ConfirmacionFallida {
        /// Pedido de la compra, para poder revertir el cobro.
        pedido: PedidoId,
        /// Motivo por el que falló la confirmación.
        motivo: String,
    },
}
