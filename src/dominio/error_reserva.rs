//! Errores propios del dominio de reservas.

use crate::dominio::PedidoId;
use std::fmt;
use std::sync::PoisonError;

/// Motivos por los que una operación sobre un evento puede ser rechazada.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ErrorReserva {
    /// La grilla pedida no tiene filas o columnas, o su tamaño no entra en `u32`.
    DimensionInvalida,
    /// El evento no figura en el catálogo del motor.
    EventoInexistente(u32),
    /// Se intentó reservar sin indicar ningún asiento.
    SolicitudVacia,
    /// Se pidió una sugerencia de 0 asientos.
    CantidadInvalida,
    /// No hay suficientes asientos libres para la cantidad pedida.
    SinDisponibilidad(usize),
    /// El asiento no existe en el evento.
    AsientoInexistente(u32),
    /// El mismo asiento figura más de una vez en la solicitud.
    AsientosDuplicados(u32),
    /// El asiento está reservado (y vigente) o vendido.
    AsientoNoDisponible(u32),
    /// El pedido ya tiene una reserva vigente sobre otro conjunto de asientos.
    PedidoConOtroConjunto(PedidoId),
    /// El pedido no tiene una reserva a su nombre (nunca existió, venció y fue
    /// desalojada, ya se confirmó o fue liberada).
    ReservaNoVigente(PedidoId),
    /// Un lock quedó envenenado porque otro hilo entró en pánico con el estado tomado.
    LockEnvenenado,
    /// El hilo que atiende el evento dejó de responder (por ejemplo, porque entró en pánico).
    CanalCerrado,
    /// Invariante rota: el índice interno referencia un asiento que no existe.
    AsientoInconsistente(u32),
    /// Invariante rota: el índice de un pedido no concuerda con el estado de sus asientos.
    PedidoInconsistente(PedidoId),
    /// El pedido tiene una operación en vuelo pendiente de commit en WAL/replicación.
    OperacionPendiente(PedidoId),
    /// La operación se escribió/envió pero no obtuvo quórum dentro del timeout (resultado incierto).
    OperacionIncierta(String),
}

impl fmt::Display for ErrorReserva {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::DimensionInvalida => write!(f, "Dimensiones de evento inválidas"),
            Self::EventoInexistente(id) => write!(f, "El evento #{} no existe", id),
            Self::SolicitudVacia => write!(f, "La solicitud no incluye asientos"),
            Self::LockEnvenenado => write!(
                f,
                "Estado interno del motor inconsistente (lock envenenado)"
            ),
            Self::CanalCerrado => write!(f, "El hilo que atiende el evento dejó de responder"),
            Self::CantidadInvalida => write!(f, "La cantidad de asientos debe ser al menos 1"),
            Self::SinDisponibilidad(n) => {
                write!(f, "No hay {} asientos disponibles", n)
            }
            Self::AsientoInexistente(id) => {
                write!(f, "El asiento #{} no existe en este evento", id)
            }
            Self::AsientosDuplicados(id) => {
                write!(f, "El asiento #{} está repetido en la solicitud", id)
            }
            Self::AsientoNoDisponible(id) => {
                write!(f, "El asiento #{} ya no se encuentra libre", id)
            }
            Self::PedidoConOtroConjunto(pedido) => write!(
                f,
                "El pedido {} ya reservó un conjunto distinto de asientos",
                pedido
            ),
            Self::ReservaNoVigente(pedido) => {
                write!(f, "El pedido {} no tiene una reserva vigente", pedido)
            }
            Self::AsientoInconsistente(id) => write!(
                f,
                "Estado inconsistente: el índice referencia el asiento #{}, que no existe",
                id
            ),
            Self::PedidoInconsistente(pedido) => write!(
                f,
                "Estado inconsistente: el índice del pedido {} no concuerda con sus asientos",
                pedido
            ),
            Self::OperacionPendiente(pedido) => write!(
                f,
                "El pedido {} ya tiene una operación pendiente de confirmación durable",
                pedido
            ),
            Self::OperacionIncierta(detalle) => write!(
                f,
                "Resultado incierto: no se pudo confirmar el quórum ({detalle})"
            ),
        }
    }
}

impl std::error::Error for ErrorReserva {}

/// Permite propagar con `?` un lock envenenado, sea cual sea el dato que protegía.
impl<T> From<PoisonError<T>> for ErrorReserva {
    fn from(_: PoisonError<T>) -> Self {
        Self::LockEnvenenado
    }
}
