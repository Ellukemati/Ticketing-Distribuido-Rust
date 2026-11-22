//! Orquestación de la compra: reserva, cobro y confirmación o liberación.

pub mod gestor_pagos;
pub mod gestor_pagos_sin_cobro;
pub mod gestor_pagos_tcp;
pub mod orquestador_compra;
pub mod resultado_cobro;
pub mod resultado_compra;
pub mod solicitud_compra;

pub use gestor_pagos::GestorPagos;
pub use gestor_pagos_sin_cobro::GestorPagosSinCobro;
pub use gestor_pagos_tcp::GestorPagosTcp;
pub use orquestador_compra::OrquestadorCompra;
pub use resultado_cobro::ResultadoCobro;
pub use resultado_compra::ResultadoCompra;
pub use solicitud_compra::SolicitudCompra;
