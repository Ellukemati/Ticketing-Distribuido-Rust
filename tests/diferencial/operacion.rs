//! Una operación del trait `MotorReserva`, para armar y reproducir secuencias.

use super::respuesta::Respuesta;
use tp_besteffort::dominio::{MotorReserva, PedidoId};

/// Operación que se aplica igual a la referencia y a cada motor.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Operacion {
    /// `sugerir_asientos`.
    Sugerir {
        /// Evento consultado.
        evento: u32,
        /// Cantidad de asientos pedida.
        cantidad: usize,
        /// Instante (ms).
        ahora: u64,
    },
    /// `reservar_asientos`.
    Reservar {
        /// Evento donde se reserva.
        evento: u32,
        /// Asientos pedidos, tal cual (pueden ser inválidos o repetidos).
        asientos: Vec<u32>,
        /// Pedido que reserva.
        pedido: PedidoId,
        /// Instante (ms).
        ahora: u64,
    },
    /// `confirmar_reserva`.
    Confirmar {
        /// Evento del pedido.
        evento: u32,
        /// Pedido a confirmar.
        pedido: PedidoId,
    },
    /// `liberar_reserva`.
    Liberar {
        /// Evento del pedido.
        evento: u32,
        /// Pedido a liberar.
        pedido: PedidoId,
    },
    /// `validar_ingreso`.
    Validar {
        /// Evento en el que se valida.
        evento: u32,
        /// Ticket presentado en el molinete.
        ticket_id: String,
    },
}

impl Operacion {
    /// Instante de la operación, si es de las que lo reciben.
    pub fn ahora(&self) -> Option<u64> {
        match self {
            Self::Sugerir { ahora, .. } | Self::Reservar { ahora, .. } => Some(*ahora),
            _ => None,
        }
    }

    /// Ejecuta la operación sobre un motor y devuelve su respuesta.
    pub fn ejecutar_en(&self, motor: &dyn MotorReserva) -> Respuesta {
        match self {
            Self::Sugerir {
                evento,
                cantidad,
                ahora,
            } => Respuesta::Sugerencia(motor.sugerir_asientos(*evento, *cantidad, *ahora)),
            Self::Reservar {
                evento,
                asientos,
                pedido,
                ahora,
            } => Respuesta::Reserva(motor.reservar_asientos(*evento, asientos, *pedido, *ahora)),
            Self::Confirmar { evento, pedido } => {
                Respuesta::Tickets(motor.confirmar_reserva(*evento, *pedido))
            }
            Self::Liberar { evento, pedido } => {
                Respuesta::Liberacion(motor.liberar_reserva(*evento, *pedido))
            }
            Self::Validar { evento, ticket_id } => {
                Respuesta::Ingreso(motor.validar_ingreso(*evento, ticket_id, 1))
            }
        }
    }
}
