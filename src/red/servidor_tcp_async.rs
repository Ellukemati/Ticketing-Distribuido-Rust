//! Servidor TCP asíncrono que atiende una tarea Tokio por conexión.

use crate::constantes::MAX_BYTES_LINEA_SOLICITUD;
use crate::protocolo::RespuestaServidor;
use crate::red::sesion_cliente::SesionCliente;
use std::io;
use std::net::SocketAddr;
use std::sync::Arc;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};

/// Listener TCP asíncrono que crea una tarea Tokio por cada conexión de cliente.
pub struct ServidorTcpAsync {
    listener: TcpListener,
    sesion: Arc<SesionCliente>,
}

impl ServidorTcpAsync {
    /// Asocia un listener asíncrono a la dirección indicada.
    pub async fn nuevo(direccion: &str, sesion: Arc<SesionCliente>) -> Result<Self, String> {
        let listener = TcpListener::bind(direccion)
            .await
            .map_err(|error| format!("No se pudo abrir el listener TCP asíncrono: {error}"))?;
        Ok(Self { listener, sesion })
    }

    /// Devuelve la dirección local asignada al listener.
    pub fn direccion_local(&self) -> io::Result<SocketAddr> {
        self.listener.local_addr()
    }

    /// Acepta conexiones indefinidamente y crea una tarea Tokio por cada una.
    pub async fn servir(&self) -> io::Result<()> {
        loop {
            let (conexion, _) = self.listener.accept().await?;
            let sesion = Arc::clone(&self.sesion);
            tokio::spawn(async move {
                let _ = atender_conexion(conexion, sesion).await;
            });
        }
    }
}

async fn atender_conexion(conexion: TcpStream, sesion: Arc<SesionCliente>) -> io::Result<()> {
    let (lectura, mut escritura) = conexion.into_split();
    let mut lector = BufReader::new(lectura);

    while let Some(linea) = leer_linea_acotada(&mut lector).await? {
        let respuesta = match String::from_utf8(linea) {
            Ok(linea) => {
                let linea = linea.trim_end_matches(['\r', '\n']).to_owned();
                let sesion = Arc::clone(&sesion);
                tokio::task::spawn_blocking(move || sesion.procesar_linea(&linea))
                    .await
                    .map_err(|_| {
                        io::Error::other("La tarea bloqueante de procesamiento finalizó")
                    })?
            }
            Err(_) => serializar_error("La solicitud debe estar codificada en UTF-8"),
        };
        escritura.write_all(respuesta.as_bytes()).await?;
        escritura.write_all(b"\n").await?;
        escritura.flush().await?;
    }

    Ok(())
}

async fn leer_linea_acotada(
    lector: &mut BufReader<tokio::net::tcp::OwnedReadHalf>,
) -> io::Result<Option<Vec<u8>>> {
    let mut linea = Vec::with_capacity(MAX_BYTES_LINEA_SOLICITUD);

    loop {
        let (cantidad, contiene_salto, excede_maximo) = {
            let buffer = lector.fill_buf().await?;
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
                descartar_hasta_salto(lector).await?;
            }
            return Ok(Some(Vec::new()));
        }

        {
            let buffer = lector.fill_buf().await?;
            linea.extend_from_slice(&buffer[..cantidad]);
        }
        lector.consume(cantidad);

        if contiene_salto {
            return Ok(Some(linea));
        }
    }
}

async fn descartar_hasta_salto(
    lector: &mut BufReader<tokio::net::tcp::OwnedReadHalf>,
) -> io::Result<()> {
    loop {
        let (cantidad, contiene_salto) = {
            let buffer = lector.fill_buf().await?;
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
