//! Un hilo de carga hablando con un motor compartido.

use super::servicio::Servicio;
use crate::constantes::BENCH_MOLINETE;
use crate::dominio::error_reserva::ErrorReserva;
use crate::dominio::motor_reserva::MotorReserva;
use crate::dominio::resultado_reserva::ResultadoReserva;
use crate::dominio::sugerencia::Sugerencia;
use crate::dominio::ticket::Ticket;
use crate::dominio::PedidoId;

/// Referencia a un motor que comparten todos los hilos de carga; cada hilo tiene la suya.
pub struct ServicioMotor<'a> {
    motor: &'a dyn MotorReserva,
}

impl<'a> ServicioMotor<'a> {
    /// Envuelve `motor`.
    pub fn nuevo(motor: &'a dyn MotorReserva) -> Self {
        Self { motor }
    }
}

impl Servicio for ServicioMotor<'_> {
    fn sugerir(
        &mut self,
        evento: u32,
        cantidad: usize,
        ahora: u64,
    ) -> Result<Sugerencia, ErrorReserva> {
        self.motor.sugerir_asientos(evento, cantidad, ahora)
    }

    fn reservar(
        &mut self,
        evento: u32,
        asientos: &[u32],
        pedido: PedidoId,
        ahora: u64,
    ) -> Result<ResultadoReserva, ErrorReserva> {
        self.motor
            .reservar_asientos(evento, asientos, pedido, ahora)
    }

    fn confirmar(&mut self, evento: u32, pedido: PedidoId) -> Result<Vec<Ticket>, ErrorReserva> {
        self.motor.confirmar_reserva(evento, pedido)
    }

    fn liberar(&mut self, evento: u32, pedido: PedidoId) -> Result<(), ErrorReserva> {
        self.motor.liberar_reserva(evento, pedido)
    }

    fn validar(&mut self, evento: u32, ticket_id: &str) -> Result<bool, ErrorReserva> {
        self.motor
            .validar_ingreso(evento, ticket_id, BENCH_MOLINETE)
    }
}
