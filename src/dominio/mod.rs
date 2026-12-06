//! Entidades y reglas del negocio del sistema de boletería y molinetes.

pub mod asiento;
pub mod error_reserva;
pub mod estado_asiento;
pub mod evento;
pub mod motor_reserva;
pub mod motor_transaccional;
pub mod operacion_motor;
pub mod preparacion;
pub mod reserva_activa;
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
pub use motor_transaccional::MotorTransaccional;
pub use operacion_motor::OperacionMotor;
pub use preparacion::Preparacion;
pub use reserva_activa::ReservaActiva;
pub use resultado_reserva::ResultadoReserva;
pub use resumen_evento::ResumenEvento;
pub use sugerencia::Sugerencia;
pub use ticket::Ticket;
pub use tipo_sugerencia::TipoSugerencia;
