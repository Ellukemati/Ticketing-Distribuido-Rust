//! Contratos y estructuras de comunicación del sistema.
//!
//! El protocolo estándar y definitivo del sistema es **NDJSON (JSON delimitado por saltos de línea)**
//! sobre sockets TCP nativos.
//!
//! Las estructuras experimentales de Protocol Buffers (`prost`) se encuentran separadas
//! en el submódulo [`proto`].

pub mod analytics_response_json;
pub mod compras_analytics_json;
pub mod estado_nodo_json;
pub mod estado_pago;
pub mod evento_analytics_json;
pub mod evento_resumen_json;
pub mod formato_protocolo;
pub mod ingreso_request_json;
pub mod ingreso_response_json;
pub mod listar_eventos_response_json;
pub mod proto;
pub mod reservar_request_json;
pub mod reservar_response_json;
pub mod respuesta_mail_json;
pub mod respuesta_pago_json;
pub mod respuesta_servidor;
pub mod solicitud_cliente;
pub mod solicitud_mail_json;
pub mod solicitud_pago_json;
pub mod sugerir_request_json;
pub mod sugerir_response_json;

pub use analytics_response_json::AnalyticsResponseJson;
pub use compras_analytics_json::ComprasAnalyticsJson;
pub use estado_nodo_json::EstadoNodoJson;
pub use estado_pago::EstadoPago;
pub use evento_analytics_json::EventoAnalyticsJson;
pub use evento_resumen_json::EventoResumenJson;
pub use formato_protocolo::FormatoProtocolo;
pub use ingreso_request_json::IngresoRequestJson;
pub use ingreso_response_json::IngresoResponseJson;
pub use listar_eventos_response_json::ListarEventosResponseJson;
pub use reservar_request_json::ReservarRequestJson;
pub use reservar_response_json::ReservarResponseJson;
pub use respuesta_mail_json::RespuestaMailJson;
pub use respuesta_pago_json::RespuestaPagoJson;
pub use respuesta_servidor::RespuestaServidor;
pub use solicitud_cliente::SolicitudCliente;
pub use solicitud_mail_json::SolicitudMailJson;
pub use solicitud_pago_json::SolicitudPagoJson;
pub use sugerir_request_json::SugerirRequestJson;
pub use sugerir_response_json::SugerirResponseJson;
