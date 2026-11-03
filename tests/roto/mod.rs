//! Motor de reserva con defectos deliberados, para probar los casos de `tests/comun`.

pub mod defecto;
pub mod motor_reserva_roto;

pub use defecto::Defecto;
pub use motor_reserva_roto::MotorReservaRoto;
