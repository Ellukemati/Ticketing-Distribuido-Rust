//! Orquestación de la compra: reserva, cobro y confirmación o liberación.

pub mod conexion_lineas;
pub mod configuracion_cola_mail;
pub mod gestor_pagos;
pub mod gestor_pagos_sin_cobro;
pub mod gestor_pagos_tcp;
pub mod notificador_mail;
pub mod notificador_mail_en_cola;
pub mod notificador_mail_sin_envio;
pub mod notificador_mail_tcp;
pub mod orquestador_compra;
pub mod registro_compras;
pub mod registro_compras_sin_registro;
pub mod registro_mails_fallidos;
pub mod resultado_cobro;
pub mod resultado_compra;
pub mod resultado_notificacion;
pub mod solicitud_compra;

pub use configuracion_cola_mail::ConfiguracionColaMail;
pub use gestor_pagos::GestorPagos;
pub use gestor_pagos_sin_cobro::GestorPagosSinCobro;
pub use gestor_pagos_tcp::GestorPagosTcp;
pub use notificador_mail::NotificadorMail;
pub use notificador_mail_en_cola::NotificadorMailEnCola;
pub use notificador_mail_sin_envio::NotificadorMailSinEnvio;
pub use notificador_mail_tcp::NotificadorMailTcp;
pub use orquestador_compra::OrquestadorCompra;
pub use registro_compras::RegistroCompras;
pub use registro_compras_sin_registro::RegistroComprasSinRegistro;
pub use registro_mails_fallidos::RegistroMailsFallidos;
pub use resultado_cobro::ResultadoCobro;
pub use resultado_compra::ResultadoCompra;
pub use resultado_notificacion::ResultadoNotificacion;
pub use solicitud_compra::SolicitudCompra;
