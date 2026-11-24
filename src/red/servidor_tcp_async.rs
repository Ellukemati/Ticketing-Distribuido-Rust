//! Servidor TCP asíncrono que atiende una tarea Tokio por conexión.

use crate::constantes::{
    MAX_BYTES_LINEA_SOLICITUD, MAX_CONEXIONES_CLIENTES, PAUSA_ERROR_ACCEPT_MS,
    TIMEOUT_IO_CLIENTE_SEGUNDOS,
};
use crate::protocolo::RespuestaServidor;
use crate::red::sesion_cliente::SesionCliente;
use std::io;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{watch, Semaphore};
use tokio::time::{sleep, timeout};

/// Listener TCP asíncrono que crea una tarea Tokio por cada conexión de cliente.
///
/// Se puede detener desde cualquier hilo con [`ServidorTcpAsync::detener`]: `servir`
/// espera a la vez el próximo `accept` y la señal de detención, y termina en cuanto
/// llega la señal. Acota las conexiones simultáneas con un [`Semaphore`] y aplica
/// timeouts de lectura/escritura por conexión.
pub struct ServidorTcpAsync {
    listener: TcpListener,
    sesion: Arc<SesionCliente>,
    detencion: watch::Sender<bool>,
    semaforo_conexiones: Arc<Semaphore>,
}

impl ServidorTcpAsync {
    /// Asocia un listener asíncrono a la dirección indicada.
    pub async fn nuevo(direccion: &str, sesion: Arc<SesionCliente>) -> Result<Self, String> {
        let listener = TcpListener::bind(direccion)
            .await
            .map_err(|error| format!("No se pudo abrir el listener TCP asíncrono: {error}"))?;
        let (detencion, _) = watch::channel(false);
        Ok(Self {
            listener,
            sesion,
            detencion,
            semaforo_conexiones: Arc::new(Semaphore::new(MAX_CONEXIONES_CLIENTES)),
        })
    }

    /// Devuelve la dirección local asignada al listener.
    pub fn direccion_local(&self) -> io::Result<SocketAddr> {
        self.listener.local_addr()
    }

    /// Acepta conexiones y crea una tarea Tokio por cada una, hasta que se llame a
    /// [`ServidorTcpAsync::detener`].
    ///
    /// Aplica contrapresión real: espera un cupo en el semáforo **antes** de llamar a
    /// `accept()`, dejando que el kernel encole en el backlog TCP las conexiones excedentes
    /// en lugar de descartarlas. Los errores transitorios en `accept()` se registran sin
    /// tumbar el servidor.
    pub async fn servir(&self) -> io::Result<()> {
        let mut detencion = self.detencion.subscribe();
        loop {
            let permiso = tokio::select! {
                biased;
                _ = detencion.wait_for(|detenido| *detenido) => return Ok(()),
                adquirido = Arc::clone(&self.semaforo_conexiones).acquire_owned() => match adquirido {
                    Ok(permiso) => permiso,
                    Err(_) => return Ok(()),
                },
            };
            let aceptada = tokio::select! {
                biased;
                _ = detencion.wait_for(|detenido| *detenido) => return Ok(()),
                aceptada = self.listener.accept() => aceptada,
            };
            let (conexion, _) = match aceptada {
                Ok(par) => par,
                Err(error) => {
                    drop(permiso);
                    eprintln!("[RED] Error transitorio en accept(): {error}");
                    sleep(Duration::from_millis(PAUSA_ERROR_ACCEPT_MS)).await;
                    continue;
                }
            };
            let sesion = Arc::clone(&self.sesion);
            tokio::spawn(async move {
                let _permiso = permiso;
                let _ = atender_conexion(conexion, sesion).await;
            });
        }
    }

    /// Pide a `servir` que deje de aceptar conexiones. Es idempotente y no bloquea.
    pub fn detener(&self) {
        self.detencion.send_replace(true);
    }
}

async fn atender_conexion(conexion: TcpStream, sesion: Arc<SesionCliente>) -> io::Result<()> {
    let timeout_io = Duration::from_secs(TIMEOUT_IO_CLIENTE_SEGUNDOS);
    let _ = conexion.set_nodelay(true);
    let (lectura, mut escritura) = conexion.into_split();
    let mut lector = BufReader::new(lectura);

    while let Some(mut linea) = timeout(timeout_io, leer_linea_acotada(&mut lector))
        .await
        .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "Timeout de lectura del cliente"))??
    {
        while matches!(linea.last(), Some(b'\r' | b'\n')) {
            linea.pop();
        }
        let mut respuesta = match String::from_utf8(linea) {
            Ok(linea) => {
                let sesion = Arc::clone(&sesion);
                tokio::task::spawn_blocking(move || sesion.procesar_linea(&linea))
                    .await
                    .map_err(|_| {
                        io::Error::other("La tarea bloqueante de procesamiento finalizó")
                    })?
            }
            Err(_) => serializar_error("La solicitud debe estar codificada en UTF-8"),
        };
        respuesta.push('\n');
        timeout(timeout_io, async {
            escritura.write_all(respuesta.as_bytes()).await?;
            escritura.flush().await
        })
        .await
        .map_err(|_| {
            io::Error::new(io::ErrorKind::TimedOut, "Timeout de escritura al cliente")
        })??;
    }

    Ok(())
}

async fn leer_linea_acotada(
    lector: &mut BufReader<tokio::net::tcp::OwnedReadHalf>,
) -> io::Result<Option<Vec<u8>>> {
    let mut linea = Vec::with_capacity(256);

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
