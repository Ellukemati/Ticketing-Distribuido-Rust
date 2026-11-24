//! Funciones comunes para hablar por TCP con un servicio externo, un mensaje JSON por línea.
//!
//! Las usan los clientes de los servicios externos (el procesador de pagos y el servicio
//! de mail). Ninguna guarda estado, así que no hay nada que proteger con locks. El parámetro
//! `servicio` es solo el nombre con el que se nombra al servicio en los mensajes de error
//! (por ejemplo, `"procesador de pagos"`).

use crate::constantes::MAX_BYTES_LINEA_SOLICITUD;
use serde::de::DeserializeOwned;
use serde::Serialize;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpStream, ToSocketAddrs};
use std::time::Duration;

/// Abre una conexión a `direccion` (`host:puerto`) y le fija los timeouts.
///
/// El `timeout` se aplica a cada paso por separado: conectar, escribir y leer.
pub fn abrir(direccion: &str, timeout: Duration, servicio: &str) -> Result<TcpStream, String> {
    let direcciones: Vec<_> = direccion
        .to_socket_addrs()
        .map_err(|error| format!("Dirección del {servicio} inválida {direccion}: {error}"))?
        .collect();
    if direcciones.is_empty() {
        return Err(format!(
            "La dirección del {servicio} {direccion} no se resuelve"
        ));
    }
    let mut ultimo_error = String::new();
    let mut conexion_ok = None;
    for resuelta in direcciones {
        match TcpStream::connect_timeout(&resuelta, timeout) {
            Ok(conexion) => {
                conexion_ok = Some(conexion);
                break;
            }
            Err(error) => {
                ultimo_error = format!("No se pudo conectar con el {servicio}: {error}");
            }
        }
    }
    let conexion = conexion_ok.ok_or(ultimo_error)?;
    let _ = conexion.set_nodelay(true);
    conexion
        .set_read_timeout(Some(timeout))
        .and_then(|()| conexion.set_write_timeout(Some(timeout)))
        .map_err(|error| format!("No se pudo fijar el timeout de la conexión: {error}"))?;
    Ok(conexion)
}

/// Envía `valor` como una línea JSON terminada en salto de línea.
pub fn enviar_json<T: Serialize>(
    conexion: &mut TcpStream,
    valor: &T,
    servicio: &str,
) -> Result<(), String> {
    let mut linea = serde_json::to_string(valor).map_err(|error| {
        format!("No se pudo serializar la solicitud para el {servicio}: {error}")
    })?;
    linea.push('\n');
    conexion
        .write_all(linea.as_bytes())
        .and_then(|()| conexion.flush())
        .map_err(|error| format!("No se pudo enviar la solicitud al {servicio}: {error}"))
}

/// Lee una línea de respuesta, con un tamaño máximo, y la interpreta como JSON.
///
/// Falla si el servicio no responde a tiempo, si cierra la conexión sin responder o si la
/// respuesta no se puede interpretar.
pub fn leer_json<R: DeserializeOwned>(conexion: &TcpStream, servicio: &str) -> Result<R, String> {
    let limite = u64::try_from(MAX_BYTES_LINEA_SOLICITUD).unwrap_or(u64::MAX);
    let mut lector = BufReader::new(conexion.take(limite));
    let mut linea = String::new();
    let leidos = lector
        .read_line(&mut linea)
        .map_err(|error| format!("No se recibió respuesta del {servicio}: {error}"))?;
    if leidos == 0 {
        return Err(format!("El {servicio} cerró la conexión sin responder"));
    }
    serde_json::from_str(linea.trim_end())
        .map_err(|error| format!("Respuesta ilegible del {servicio}: {error}"))
}
