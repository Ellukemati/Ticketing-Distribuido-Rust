//! Lo que la carga necesita de un motor, con `&mut self` para poder medir también la referencia.

use crate::dominio::error_reserva::ErrorReserva;
use crate::dominio::resultado_reserva::ResultadoReserva;
use crate::dominio::sugerencia::Sugerencia;
use crate::dominio::ticket::Ticket;
use crate::dominio::PedidoId;

/// Las cinco operaciones del trait `MotorReserva`, pero con `&mut self`.
///
/// `MotorReserva` usa `&self` y exige `Sync`, así que `EstadoEvento` en un solo hilo (la
/// referencia) no puede implementarlo. Este trait deja escribir la carga una sola vez y
/// correrla contra un motor (`ServicioMotor`) o contra la referencia (`ServicioReferencia`).
pub trait Servicio {
    /// Ver `MotorReserva::sugerir_asientos`.
    fn sugerir(
        &mut self,
        evento: u32,
        cantidad: usize,
        ahora: u64,
    ) -> Result<Sugerencia, ErrorReserva>;

    /// Ver `MotorReserva::reservar_asientos`.
    fn reservar(
        &mut self,
        evento: u32,
        asientos: &[u32],
        pedido: PedidoId,
        ahora: u64,
    ) -> Result<ResultadoReserva, ErrorReserva>;

    /// Ver `MotorReserva::confirmar_reserva`.
    fn confirmar(&mut self, evento: u32, pedido: PedidoId) -> Result<Vec<Ticket>, ErrorReserva>;

    /// Ver `MotorReserva::liberar_reserva`.
    fn liberar(&mut self, evento: u32, pedido: PedidoId) -> Result<(), ErrorReserva>;

    /// Ver `MotorReserva::validar_ingreso`.
    fn validar(&mut self, evento: u32, ticket_id: &str) -> Result<bool, ErrorReserva>;
}
