//! Gestor de pagos que habla por TCP con el procesador de pagos.

use crate::compra::gestor_pagos::GestorPagos;
use crate::compra::resultado_cobro::ResultadoCobro;
use crate::constantes::MAX_BYTES_LINEA_SOLICITUD;
use crate::protocolo::estado_pago::EstadoPago;
use crate::protocolo::respuesta_pago_json::RespuestaPagoJson;
use crate::protocolo::solicitud_pago_json::SolicitudPagoJson;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpStream, ToSocketAddrs};
use std::time::Duration;

/// Cobra conectándose al procesador de pagos (en desarrollo, `mock_pagos`).
///
/// Cada cobro abre su propia conexión, manda la solicitud como una línea JSON y espera
/// una línea JSON de respuesta. No guarda estado entre cobros, así que muchos hilos
/// pueden usar el mismo gestor a la vez sin ningún lock.
///
/// El `timeout` se aplica a cada espera por separado (conectar, enviar, recibir): un
/// cobro puede tardar hasta unas tres veces ese tiempo antes de darse por incierto.
pub struct GestorPagosTcp {
    direccion: String,
    timeout: Duration,
}

impl GestorPagosTcp {
    /// Crea un gestor que cobra en `direccion` (`host:puerto`) y espera como máximo
    /// `timeout` en cada paso.
    pub fn nuevo(direccion: impl Into<String>, timeout: Duration) -> Self {
        Self {
            direccion: direccion.into(),
            timeout,
        }
    }

    /// Hace el cobro de punta a punta. Cualquier fallo se devuelve como texto.
    fn intentar_cobro(&self, solicitud: &SolicitudPagoJson) -> Result<ResultadoCobro, String> {
        let mut conexion = self.conectar()?;
        enviar(&mut conexion, solicitud)?;
        let respuesta = leer_respuesta(&conexion)?;

        if respuesta.transaccion_id != solicitud.transaccion_id {
            return Err(format!(
                "El procesador respondió por la transacción {} y se pidió {}",
                respuesta.transaccion_id, solicitud.transaccion_id
            ));
        }

        Ok(match respuesta.estado {
            EstadoPago::Aprobado => ResultadoCobro::Aprobado,
            EstadoPago::Rechazado => ResultadoCobro::Rechazado {
                motivo: respuesta.mensaje,
            },
            EstadoPago::ErrorServicio => ResultadoCobro::Incierto {
                motivo: respuesta.mensaje,
            },
        })
    }

    /// Abre la conexión al procesador y le fija los timeouts de lectura y escritura.
    fn conectar(&self) -> Result<TcpStream, String> {
        let direccion = self
            .direccion
            .to_socket_addrs()
            .map_err(|error| format!("Dirección de pagos inválida {}: {error}", self.direccion))?
            .next()
            .ok_or_else(|| format!("La dirección de pagos {} no se resuelve", self.direccion))?;
        let conexion = TcpStream::connect_timeout(&direccion, self.timeout)
            .map_err(|error| format!("No se pudo conectar con el procesador de pagos: {error}"))?;
        conexion
            .set_read_timeout(Some(self.timeout))
            .and_then(|()| conexion.set_write_timeout(Some(self.timeout)))
            .map_err(|error| format!("No se pudo fijar el timeout de la conexión: {error}"))?;
        Ok(conexion)
    }
}

impl GestorPagos for GestorPagosTcp {
    fn cobrar(&self, solicitud: &SolicitudPagoJson) -> ResultadoCobro {
        self.intentar_cobro(solicitud)
            .unwrap_or_else(|motivo| ResultadoCobro::Incierto { motivo })
    }
}

/// Envía la solicitud como una línea JSON terminada en salto de línea.
fn enviar(conexion: &mut TcpStream, solicitud: &SolicitudPagoJson) -> Result<(), String> {
    let mut linea = serde_json::to_string(solicitud)
        .map_err(|error| format!("No se pudo serializar el cobro: {error}"))?;
    linea.push('\n');
    conexion
        .write_all(linea.as_bytes())
        .and_then(|()| conexion.flush())
        .map_err(|error| format!("No se pudo enviar el cobro: {error}"))
}

/// Lee una línea de respuesta, con un tamaño máximo, y la interpreta como JSON.
fn leer_respuesta(conexion: &TcpStream) -> Result<RespuestaPagoJson, String> {
    let limite = u64::try_from(MAX_BYTES_LINEA_SOLICITUD).unwrap_or(u64::MAX);
    let mut lector = BufReader::new(conexion.take(limite));
    let mut linea = String::new();
    let leidos = lector
        .read_line(&mut linea)
        .map_err(|error| format!("No se recibió respuesta del procesador de pagos: {error}"))?;
    if leidos == 0 {
        return Err(String::from(
            "El procesador de pagos cerró la conexión sin responder",
        ));
    }
    serde_json::from_str(linea.trim_end())
        .map_err(|error| format!("Respuesta ilegible del procesador de pagos: {error}"))
}
