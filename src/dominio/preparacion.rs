//! Resultado de la fase `preparar` de [`MotorTransaccional`](crate::dominio::MotorTransaccional).

use crate::dominio::{PedidoId, ResultadoReserva, Ticket};
use crate::persistencia::TipoOperacionWal;

/// Evidencia de una operación validada y marcada como pendiente en memoria, lista para el WAL.
///
/// Una vez obtenida una `Preparacion`, los recursos involucrados quedan en estado tentativo
/// (`PendienteReserva`, `Confirmando`, `Liberando` o `Validando`) y ningún otro hilo puede
/// tocarlos hasta que se invoque `completar` (infalible) o `descartar`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Preparacion {
    /// Evento al que pertenece la operación.
    pub evento_id: u32,
    /// Identificador del pedido involucrado (0 para validaciones de molinete).
    pub pedido: PedidoId,
    /// Timestamp Unix en milisegundos de la operación.
    pub timestamp: u64,
    /// Identificador de transacción para el WAL (`TX-{evento}-P{pedido}` o `MOL-...`).
    pub transaccion_id: String,
    /// Registro WAL a persistir, o `None` si la operación fue un no-op idempotente ya aplicado.
    pub tipo_wal: Option<TipoOperacionWal>,
    /// Resultado de reserva (si la operación fue `Reservar`).
    pub resultado_reserva: Option<ResultadoReserva>,
    /// Tickets emitidos (si la operación fue `Confirmar`).
    pub tickets: Vec<Ticket>,
    /// Indica si el ingreso fue habilitado (si la operación fue `ValidarIngreso`).
    pub ingreso_permitido: bool,
    /// Vencimiento previo de la reserva, usado si hubiera que descartar `Confirmando`/`Liberando`.
    pub vence_previo: u64,
}
