//! Motor de reserva con defectos deliberados, para probar los casos de `tests/comun`.
//!
//! Cada archivo de tests usa solo una parte de este módulo, por eso se permite código sin usar.
#![allow(dead_code)]

pub mod defecto;
pub mod motor_reserva_roto;

pub use defecto::Defecto;
pub use motor_reserva_roto::MotorReservaRoto;
