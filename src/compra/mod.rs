//! Orquestación de la compra: reserva, cobro y confirmación o liberación.

pub mod gestor_pagos;
pub mod resultado_cobro;

pub use gestor_pagos::GestorPagos;
pub use resultado_cobro::ResultadoCobro;
