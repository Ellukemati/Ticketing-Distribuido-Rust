//! Entidades y reglas del negocio del sistema de boletería y molinetes.

pub mod asiento;
pub mod error_reserva;
pub mod estado_asiento;
pub mod evento;
pub mod motor_reserva;
pub mod motor_reserva_mock;
pub mod resultado_reserva;
pub mod resumen_evento;
pub mod sugerencia;
pub mod ticket;
pub mod tipo_sugerencia;

/// Identificador de un pedido de compra, asignado por quien invoca al motor.
pub type PedidoId = u64;

pub use asiento::Asiento;
pub use error_reserva::ErrorReserva;
pub use estado_asiento::EstadoAsiento;
pub use evento::Evento;
pub use motor_reserva::MotorReserva;
pub use motor_reserva_mock::MotorReservaMock;
pub use resultado_reserva::ResultadoReserva;
pub use resumen_evento::ResumenEvento;
pub use sugerencia::Sugerencia;
pub use ticket::Ticket;
pub use tipo_sugerencia::TipoSugerencia;
