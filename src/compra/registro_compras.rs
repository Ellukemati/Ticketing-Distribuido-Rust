//! Contrato del registro de lo que ocurre en una compra.

use crate::compra::resultado_cobro::ResultadoCobro;
use crate::compra::solicitud_compra::SolicitudCompra;
use crate::dominio::ticket::Ticket;

/// Observador de las compras: se entera de cada cobro resuelto y de cada venta confirmada.
///
/// Sirve para todo lo que necesita saber qué pasó sin intervenir en la compra: los logs de
/// los reportes impositivos, las métricas en vivo, etc. El [`OrquestadorCompra`] lo invoca
/// desde los hilos que atienden clientes, por lo que debe poder usarse desde varios a la vez.
///
/// Los métodos no devuelven nada a propósito: la venta ya está cobrada y confirmada, y un
/// registro que falla nunca la deshace. Cada implementación decide qué hacer con sus fallas.
///
/// [`OrquestadorCompra`]: crate::compra::OrquestadorCompra
pub trait RegistroCompras: Send + Sync {
    /// Se resolvió el cobro de `solicitud`, con cualquier resultado (aprobado, rechazado o
    /// incierto). Se invoca antes de vender o liberar los asientos.
    ///
    /// `ahora` es el instante (ms desde la época Unix) en que se atiende la compra.
    fn cobro_resuelto(&self, solicitud: &SolicitudCompra, cobro: &ResultadoCobro, ahora: u64);

    /// Se confirmó la venta de `solicitud` y se emitieron sus `tickets`.
    ///
    /// Solo se invoca si el cobro se aprobó y el motor confirmó la reserva.
    fn venta_confirmada(&self, solicitud: &SolicitudCompra, tickets: &[Ticket], ahora: u64);
}
