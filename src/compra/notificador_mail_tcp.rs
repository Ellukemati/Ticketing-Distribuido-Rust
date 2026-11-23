//! Notificador que envía el mail hablando por TCP con el servicio de mail.

use crate::compra::conexion_lineas::{abrir, enviar_json, leer_json};
use crate::compra::notificador_mail::NotificadorMail;
use crate::compra::resultado_notificacion::ResultadoNotificacion;
use crate::protocolo::respuesta_mail_json::RespuestaMailJson;
use crate::protocolo::solicitud_mail_json::SolicitudMailJson;
use std::time::Duration;

/// Nombre con el que los mensajes de error nombran al servicio de mail.
const SERVICIO: &str = "servicio de mail";

/// Envía el mail conectándose al servicio de mail (en desarrollo, `mock_mail`).
///
/// Hace **un solo intento** por mail: abre su propia conexión, manda la solicitud como
/// una línea JSON y espera una línea JSON de respuesta. Reintentar es tarea de quien lo
/// envuelve (`NotificadorMailEnCola`). No guarda estado entre envíos, así que muchos
/// hilos pueden usar el mismo notificador a la vez sin ningún lock.
///
/// El `timeout` se aplica a cada espera por separado (conectar, enviar, recibir). Un
/// timeout no prueba que el mail no salió: el servicio puede haberlo despachado igual, y
/// un reintento entonces lo duplicaría.
pub struct NotificadorMailTcp {
    direccion: String,
    timeout: Duration,
}

impl NotificadorMailTcp {
    /// Crea un notificador que envía a `direccion` (`host:puerto`) y espera como máximo
    /// `timeout` en cada paso.
    pub fn nuevo(direccion: impl Into<String>, timeout: Duration) -> Self {
        Self {
            direccion: direccion.into(),
            timeout,
        }
    }

    /// Hace el envío de punta a punta. Cualquier fallo se devuelve como texto.
    fn intentar_envio(
        &self,
        solicitud: &SolicitudMailJson,
    ) -> Result<ResultadoNotificacion, String> {
        let mut conexion = abrir(&self.direccion, self.timeout, SERVICIO)?;
        enviar_json(&mut conexion, solicitud, SERVICIO)?;
        let respuesta: RespuestaMailJson = leer_json(&conexion, SERVICIO)?;

        Ok(if respuesta.enviado {
            ResultadoNotificacion::Entregado
        } else {
            ResultadoNotificacion::Fallido {
                motivo: respuesta.mensaje,
            }
        })
    }
}

impl NotificadorMail for NotificadorMailTcp {
    fn notificar(&self, solicitud: &SolicitudMailJson) -> ResultadoNotificacion {
        self.intentar_envio(solicitud)
            .unwrap_or_else(|motivo| ResultadoNotificacion::Fallido { motivo })
    }
}
