//! Orquestación de la compra: reserva, cobro y confirmación o liberación.

pub mod conexion_lineas;
pub mod gestor_pagos;
pub mod gestor_pagos_sin_cobro;
pub mod gestor_pagos_tcp;
pub mod notificador_mail;
pub mod notificador_mail_sin_envio;
pub mod notificador_mail_tcp;
pub mod orquestador_compra;
pub mod resultado_cobro;
pub mod resultado_compra;
pub mod resultado_notificacion;
pub mod solicitud_compra;

pub use gestor_pagos::GestorPagos;
pub use gestor_pagos_sin_cobro::GestorPagosSinCobro;
pub use gestor_pagos_tcp::GestorPagosTcp;
pub use notificador_mail::NotificadorMail;
pub use notificador_mail_sin_envio::NotificadorMailSinEnvio;
pub use notificador_mail_tcp::NotificadorMailTcp;
pub use orquestador_compra::OrquestadorCompra;
pub use resultado_cobro::ResultadoCobro;
pub use resultado_compra::ResultadoCompra;
pub use resultado_notificacion::ResultadoNotificacion;
pub use solicitud_compra::SolicitudCompra;
