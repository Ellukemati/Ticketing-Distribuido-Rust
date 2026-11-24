//! Mensajes que `MotorMpsc` envía al hilo dueño de un evento.

use crate::dominio::error_reserva::ErrorReserva;
use crate::dominio::resultado_reserva::ResultadoReserva;
use crate::dominio::resumen_evento::ResumenEvento;
use crate::dominio::sugerencia::Sugerencia;
use crate::dominio::ticket::Ticket;
use crate::dominio::PedidoId;
use std::sync::mpsc::Sender;

/// Operación que se le pide al hilo dueño de un evento.
///
/// Cada variante lleva sus parámetros por valor (cruzan a otro hilo) y el `Sender` por
/// donde el dueño devuelve el resultado al llamador que espera.
#[derive(Debug)]
pub enum ComandoEvento {
    /// Pide el resumen de disponibilidad del evento.
    Resumir {
        /// Instante (ms) en que se hace el pedido.
        ahora: u64,
        /// Canal por el que se devuelve el resumen.
        respuesta: Sender<ResumenEvento>,
    },
    /// Pide una sugerencia de asientos sin reservar nada.
    Sugerir {
        /// Cantidad de asientos pedida.
        cantidad: usize,
        /// Instante (ms) en que se hace el pedido.
        ahora: u64,
        /// Canal por el que se devuelve la sugerencia o el error.
        respuesta: Sender<Result<Sugerencia, ErrorReserva>>,
    },
    /// Reserva, todo o nada, los asientos para un pedido.
    Reservar {
        /// Pedido que reserva.
        pedido: PedidoId,
        /// Asientos pedidos.
        asientos: Vec<u32>,
        /// Instante (ms) en que se hace el pedido.
        ahora: u64,
        /// Canal por el que se devuelve la reserva o el error.
        respuesta: Sender<Result<ResultadoReserva, ErrorReserva>>,
    },
    /// Confirma la compra de un pedido y emite sus tickets.
    Confirmar {
        /// Pedido que se confirma.
        pedido: PedidoId,
        /// Canal por el que se devuelven los tickets o el error.
        respuesta: Sender<Result<Vec<Ticket>, ErrorReserva>>,
    },
    /// Libera la reserva de un pedido.
    Liberar {
        /// Pedido que se libera.
        pedido: PedidoId,
        /// Canal por el que se devuelve el resultado.
        respuesta: Sender<Result<(), ErrorReserva>>,
    },
    /// Consulta sin consumir si un ticket existe y todavía no se usó.
    PuedeIngresar {
        /// Identificador del ticket a consultar.
        ticket_id: String,
        /// Canal por el que se devuelve si el ticket está habilitado para ingresar.
        respuesta: Sender<bool>,
    },
    /// Consume un ticket en el molinete si todavía no se usó.
    ValidarIngreso {
        /// Identificador del ticket a validar.
        ticket_id: String,
        /// Canal por el que se devuelve si el ticket entró.
        respuesta: Sender<bool>,
    },
}
