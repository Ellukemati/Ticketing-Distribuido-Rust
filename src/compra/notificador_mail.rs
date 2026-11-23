//! Contrato del notificador que usa el orquestador de compra para avisar al comprador.

use crate::compra::resultado_notificacion::ResultadoNotificacion;
use crate::protocolo::solicitud_mail_json::SolicitudMailJson;

/// Quien sabe enviar el mail con las entradas de una compra confirmada.
///
/// La implementación que envía de verdad habla por TCP con el servicio de mail (en
/// desarrollo, `mock_mail`); otra deja el mail en una cola con hilos propios para no
/// hacer esperar a quien compra. En los tests se usan implementaciones falsas.
///
/// El mail no decide la compra: cuando se pide, la venta ya está cobrada y confirmada.
/// Por eso un [`ResultadoNotificacion::Fallido`] nunca debe deshacerla; a lo sumo se
/// registra para reenviar el mail más tarde.
///
/// Debe ser `Send + Sync` porque varios hilos del servidor confirman compras a la vez
/// compartiendo el mismo notificador. Un notificador no debe tomar ningún lock del motor
/// de reservas.
pub trait NotificadorMail: Send + Sync {
    /// Pide el envío del mail y dice cómo quedó.
    fn notificar(&self, solicitud: &SolicitudMailJson) -> ResultadoNotificacion;
}
