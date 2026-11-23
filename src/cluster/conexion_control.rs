//! Funciones de I/O compartidas por las conexiones del puerto de control.

use crate::cluster::respuesta_control::RespuestaControl;
use crate::constantes::MAX_BYTES_LINEA_SOLICITUD;
use std::io::{self, BufRead, BufReader, Read, Write};
use std::net::{TcpStream, ToSocketAddrs};
use std::time::Duration;

/// Envía una línea NDJSON al puerto de control `direccion` y espera su `Ack`.
///
/// `timeout_conexion` acota el `connect` y `timeout_respuesta` cada escritura y la
/// lectura de la respuesta. Cualquier respuesta distinta de `Ack` es un error.
pub fn enviar_esperando_ack(
    direccion: &str,
    linea: &str,
    timeout_conexion: Duration,
    timeout_respuesta: Duration,
) -> io::Result<()> {
    match enviar_y_leer_respuesta(direccion, linea, timeout_conexion, timeout_respuesta)? {
        RespuestaControl::Ack => Ok(()),
        otra => Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("Se esperaba Ack y se recibió {otra:?}"),
        )),
    }
}

/// Envía una línea NDJSON al puerto de control `direccion` y devuelve la [`RespuestaControl`].
pub fn enviar_y_leer_respuesta(
    direccion: &str,
    linea: &str,
    timeout_conexion: Duration,
    timeout_respuesta: Duration,
) -> io::Result<RespuestaControl> {
    let mut conexion = conectar(direccion, timeout_conexion)?;
    let _ = conexion.set_nodelay(true);
    conexion.set_read_timeout(Some(timeout_respuesta))?;
    conexion.set_write_timeout(Some(timeout_respuesta))?;
    conexion.write_all(linea.as_bytes())?;
    conexion.flush()?;

    let respuesta = leer_linea(&mut BufReader::new(&conexion))?;
    match respuesta.map(|linea| RespuestaControl::desde_linea_ndjson(&linea)) {
        Some(Ok(resp)) => Ok(resp),
        otra => Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("Respuesta de control inválida: {otra:?}"),
        )),
    }
}

/// Conecta con la primera dirección que resuelva `direccion`, esperando a lo sumo
/// `timeout` por cada intento.
pub fn conectar(direccion: &str, timeout: Duration) -> io::Result<TcpStream> {
    let mut ultimo_error = io::Error::new(
        io::ErrorKind::NotFound,
        format!("La dirección {direccion} no resolvió a ningún socket"),
    );
    for socket in direccion.to_socket_addrs()? {
        match TcpStream::connect_timeout(&socket, timeout) {
            Ok(conexion) => return Ok(conexion),
            Err(error) => ultimo_error = error,
        }
    }
    Err(ultimo_error)
}

/// Lee una línea NDJSON de a lo sumo [`MAX_BYTES_LINEA_SOLICITUD`] bytes.
///
/// Devuelve `None` si el otro extremo cerró la conexión sin enviar nada. Una línea más
/// larga que el máximo es un error `InvalidData`: el resto del flujo ya no se puede
/// separar en mensajes, así que la conexión debe cerrarse.
pub fn leer_linea<L: BufRead>(lector: &mut L) -> io::Result<Option<String>> {
    let limite = u64::try_from(MAX_BYTES_LINEA_SOLICITUD)
        .unwrap_or(u64::MAX)
        .saturating_add(1);
    let mut linea = String::new();
    let leidos = lector.by_ref().take(limite).read_line(&mut linea)?;

    if leidos == 0 {
        return Ok(None);
    }
    if leidos > MAX_BYTES_LINEA_SOLICITUD && !linea.ends_with('\n') {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "La línea de control supera el tamaño máximo",
        ));
    }
    Ok(Some(linea))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Cursor;

    #[test]
    fn lee_lineas_sucesivas_y_detecta_el_cierre() {
        let mut lector = Cursor::new("uno\ndos\n");
        assert_eq!(leer_linea(&mut lector).unwrap().as_deref(), Some("uno\n"));
        assert_eq!(leer_linea(&mut lector).unwrap().as_deref(), Some("dos\n"));
        assert_eq!(leer_linea(&mut lector).unwrap(), None);
    }

    #[test]
    fn rechaza_una_linea_demasiado_larga() {
        let larga = "x".repeat(MAX_BYTES_LINEA_SOLICITUD + 10);
        let mut lector = Cursor::new(larga);
        let error = leer_linea(&mut lector).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::InvalidData);
    }
}
