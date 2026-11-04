//! Worker persistente del pool bloqueante de conexiones TCP.

use crate::constantes::MAX_BYTES_LINEA_SOLICITUD;
use crate::protocolo::RespuestaServidor;
use crate::red::sesion_cliente::SesionCliente;
use std::io::{BufRead, BufReader, Write};
use std::net::TcpStream;
use std::sync::mpsc::Receiver;
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};

/// Worker que recibe conexiones TCP de una cola compartida y las atiende secuencialmente.
pub struct WorkerPool {
    _hilo: JoinHandle<()>,
}

impl WorkerPool {
    /// Inicia un hilo que toma conexiones de la cola hasta que el emisor se desconecta.
    pub fn nuevo(receptor: Arc<Mutex<Receiver<TcpStream>>>, sesion: Arc<SesionCliente>) -> Self {
        let hilo = thread::spawn(move || loop {
            let conexion = {
                let receptor = match receptor.lock() {
                    Ok(receptor) => receptor,
                    Err(_) => return,
                };
                match receptor.recv() {
                    Ok(conexion) => conexion,
                    Err(_) => return,
                }
            };

            let _ = atender_conexion(conexion, &sesion);
        });

        Self { _hilo: hilo }
    }
}

fn atender_conexion(mut conexion: TcpStream, sesion: &SesionCliente) -> std::io::Result<()> {
    let clon_lectura = conexion.try_clone()?;
    let mut lector = BufReader::new(clon_lectura);

    while let Some(linea) = leer_linea_acotada(&mut lector)? {
        let respuesta = match String::from_utf8(linea) {
            Ok(linea) => sesion.procesar_linea(linea.trim_end_matches(['\r', '\n'])),
            Err(_) => serializar_error("La solicitud debe estar codificada en UTF-8"),
        };
        conexion.write_all(respuesta.as_bytes())?;
        conexion.write_all(b"\n")?;
        conexion.flush()?;
    }

    Ok(())
}

fn leer_linea_acotada(lector: &mut BufReader<TcpStream>) -> std::io::Result<Option<Vec<u8>>> {
    let mut linea = Vec::with_capacity(MAX_BYTES_LINEA_SOLICITUD);

    loop {
        let (cantidad, contiene_salto, excede_maximo) = {
            let buffer = lector.fill_buf()?;
            if buffer.is_empty() {
                return if linea.is_empty() {
                    Ok(None)
                } else {
                    Ok(Some(linea))
                };
            }

            let posicion_salto = buffer.iter().position(|byte| *byte == b'\n');
            let bytes_de_contenido = posicion_salto.unwrap_or(buffer.len());
            let cantidad = posicion_salto.map_or(buffer.len(), |posicion| posicion + 1);
            (
                cantidad,
                posicion_salto.is_some(),
                linea.len() + bytes_de_contenido > MAX_BYTES_LINEA_SOLICITUD,
            )
        };

        if excede_maximo {
            lector.consume(cantidad);
            if !contiene_salto {
                descartar_hasta_salto(lector)?;
            }
            return Ok(Some(Vec::new()));
        }

        {
            let buffer = lector.fill_buf()?;
            linea.extend_from_slice(&buffer[..cantidad]);
        }
        lector.consume(cantidad);

        if contiene_salto {
            return Ok(Some(linea));
        }
    }
}

fn descartar_hasta_salto(lector: &mut BufReader<TcpStream>) -> std::io::Result<()> {
    loop {
        let (cantidad, contiene_salto) = {
            let buffer = lector.fill_buf()?;
            if buffer.is_empty() {
                return Ok(());
            }
            match buffer.iter().position(|byte| *byte == b'\n') {
                Some(posicion) => (posicion + 1, true),
                None => (buffer.len(), false),
            }
        };
        lector.consume(cantidad);
        if contiene_salto {
            return Ok(());
        }
    }
}

fn serializar_error(mensaje: &str) -> String {
    serde_json::to_string(&RespuestaServidor::error(mensaje))
        .unwrap_or_else(|_| String::from(r#"{"tipo":"Error","mensaje":"Error interno"}"#))
}
