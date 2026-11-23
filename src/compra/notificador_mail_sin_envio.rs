//! Notificador que no envía nada.

use crate::compra::notificador_mail::NotificadorMail;
use crate::compra::resultado_notificacion::ResultadoNotificacion;
use crate::protocolo::solicitud_mail_json::SolicitudMailJson;

/// Notificador que da todo mail por entregado sin enviar nada.
///
/// Es el que usa una sesión que no tiene un servicio de mail configurado, de modo que
/// las compras se confirman igual (el mismo papel que `GestorPagosSinCobro` para los pagos).
pub struct NotificadorMailSinEnvio;

impl NotificadorMail for NotificadorMailSinEnvio {
    fn notificar(&self, _solicitud: &SolicitudMailJson) -> ResultadoNotificacion {
        ResultadoNotificacion::Entregado
    }
}
