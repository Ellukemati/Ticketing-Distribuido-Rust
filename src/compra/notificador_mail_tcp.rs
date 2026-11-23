//! Notificador que envía el mail hablando por TCP con el servicio de mail.

use crate::compra::notificador_mail::NotificadorMail;
use crate::compra::resultado_notificacion::ResultadoNotificacion;
use crate::constantes::MAX_BYTES_LINEA_SOLICITUD;
use crate::protocolo::respuesta_mail_json::RespuestaMailJson;
use crate::protocolo::solicitud_mail_json::SolicitudMailJson;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpStream, ToSocketAddrs};
use std::time::Duration;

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
        let mut conexion = self.conectar()?;
        enviar(&mut conexion, solicitud)?;
        let respuesta = leer_respuesta(&conexion)?;

        Ok(if respuesta.enviado {
            ResultadoNotificacion::Entregado
        } else {
            ResultadoNotificacion::Fallido {
                motivo: respuesta.mensaje,
            }
        })
    }

    /// Abre la conexión al servicio de mail y le fija los timeouts de lectura y escritura.
    fn conectar(&self) -> Result<TcpStream, String> {
        let direccion = self
            .direccion
            .to_socket_addrs()
            .map_err(|error| format!("Dirección de mail inválida {}: {error}", self.direccion))?
            .next()
            .ok_or_else(|| format!("La dirección de mail {} no se resuelve", self.direccion))?;
        let conexion = TcpStream::connect_timeout(&direccion, self.timeout)
            .map_err(|error| format!("No se pudo conectar con el servicio de mail: {error}"))?;
        conexion
            .set_read_timeout(Some(self.timeout))
            .and_then(|()| conexion.set_write_timeout(Some(self.timeout)))
            .map_err(|error| format!("No se pudo fijar el timeout de la conexión: {error}"))?;
        Ok(conexion)
    }
}

impl NotificadorMail for NotificadorMailTcp {
    fn notificar(&self, solicitud: &SolicitudMailJson) -> ResultadoNotificacion {
        self.intentar_envio(solicitud)
            .unwrap_or_else(|motivo| ResultadoNotificacion::Fallido { motivo })
    }
}

/// Envía la solicitud como una línea JSON terminada en salto de línea.
fn enviar(conexion: &mut TcpStream, solicitud: &SolicitudMailJson) -> Result<(), String> {
    let mut linea = serde_json::to_string(solicitud)
        .map_err(|error| format!("No se pudo serializar el mail: {error}"))?;
    linea.push('\n');
    conexion
        .write_all(linea.as_bytes())
        .and_then(|()| conexion.flush())
        .map_err(|error| format!("No se pudo enviar el mail: {error}"))
}

/// Lee una línea de respuesta, con un tamaño máximo, y la interpreta como JSON.
fn leer_respuesta(conexion: &TcpStream) -> Result<RespuestaMailJson, String> {
    let limite = u64::try_from(MAX_BYTES_LINEA_SOLICITUD).unwrap_or(u64::MAX);
    let mut lector = BufReader::new(conexion.take(limite));
    let mut linea = String::new();
    let leidos = lector
        .read_line(&mut linea)
        .map_err(|error| format!("No se recibió respuesta del servicio de mail: {error}"))?;
    if leidos == 0 {
        return Err(String::from(
            "El servicio de mail cerró la conexión sin responder",
        ));
    }
    serde_json::from_str(linea.trim_end())
        .map_err(|error| format!("Respuesta ilegible del servicio de mail: {error}"))
}
