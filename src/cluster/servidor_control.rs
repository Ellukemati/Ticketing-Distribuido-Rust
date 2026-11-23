//! Listener TCP del puerto de control: anillo, heartbeats y replicación/catch-up del WAL.

use crate::cluster::aplicador_wal::AplicadorWal;
use crate::cluster::conexion_control::leer_linea;
use crate::cluster::evento_control::EventoControl;
use crate::cluster::mensaje_control::MensajeControl;
use crate::cluster::respuesta_control::RespuestaControl;
use std::io::{self, BufReader, Write};
use std::net::{SocketAddr, TcpListener, TcpStream, ToSocketAddrs};
use std::sync::mpsc::Sender;
use std::sync::Arc;
use std::thread;

/// Servidor del puerto de control de un nodo, con un hilo por conexión entrante.
///
/// Cada conexión intercambia líneas NDJSON: un [`MensajeControl`] por línea y una
/// [`RespuestaControl`] por cada una.
///
/// - `Eleccion` y `Coordinador` se encolan hacia el actor y se responde `Ack` sin esperar a
///   que los procese, para evitar bloqueos cruzados.
/// - `Heartbeat` se responde `Ack` directamente.
/// - `SyncWal` aplica el registro en el WAL local + RAM mediante [`AplicadorWal`] **antes** de
///   responder `Ack` (o `Error` si falla).
/// - `PedirSync` devuelve un lote acotado de registros faltantes mediante `RegistrosSync`.
pub struct ServidorControl {
    listener: TcpListener,
    eventos: Sender<EventoControl>,
    aplicador_wal: Option<Arc<dyn AplicadorWal>>,
}

impl ServidorControl {
    /// Abre el listener del puerto de control.
    ///
    /// `eventos` es el canal hacia el actor que procesa elección y anuncio del líder.
    pub fn nuevo(
        direccion: impl ToSocketAddrs,
        eventos: Sender<EventoControl>,
    ) -> Result<Self, String> {
        let listener = TcpListener::bind(direccion)
            .map_err(|error| format!("No se pudo abrir el puerto de control: {error}"))?;
        Ok(Self {
            listener,
            eventos,
            aplicador_wal: None,
        })
    }

    /// Conecta un [`AplicadorWal`] para atender mensajes `SyncWal` y `PedirSync`.
    pub fn con_aplicador_wal(mut self, aplicador: Arc<dyn AplicadorWal>) -> Self {
        self.aplicador_wal = Some(aplicador);
        self
    }

    /// Devuelve la dirección local asignada al listener.
    pub fn direccion_local(&self) -> io::Result<SocketAddr> {
        self.listener.local_addr()
    }

    /// Acepta conexiones indefinidamente y atiende cada una en un hilo propio.
    pub fn servir(&self) {
        for conexion in self.listener.incoming() {
            let conexion = match conexion {
                Ok(conexion) => conexion,
                Err(error) => {
                    eprintln!("[CONTROL] No se pudo aceptar una conexión: {error}");
                    continue;
                }
            };
            let eventos = self.eventos.clone();
            let aplicador = self.aplicador_wal.clone();
            thread::spawn(move || {
                let _ = atender_conexion(conexion, &eventos, aplicador.as_deref());
            });
        }
    }
}

/// Responde cada línea de la conexión hasta que el otro extremo la cierre.
fn atender_conexion(
    conexion: TcpStream,
    eventos: &Sender<EventoControl>,
    aplicador_wal: Option<&dyn AplicadorWal>,
) -> io::Result<()> {
    let _ = conexion.set_nodelay(true);
    let mut lector = BufReader::new(conexion.try_clone()?);
    let mut escritor = conexion;

    while let Some(linea) = leer_linea(&mut lector)? {
        let mensaje = match MensajeControl::desde_linea_ndjson(&linea) {
            Ok(mensaje) => mensaje,
            Err(error) => {
                eprintln!("[CONTROL] Mensaje de control inválido: {error}");
                return Ok(());
            }
        };

        let respuesta = match mensaje {
            MensajeControl::Heartbeat => RespuestaControl::Ack,
            MensajeControl::SyncWal { registro } => match aplicador_wal {
                Some(aplicador) => match aplicador.aplicar_sync(&registro) {
                    Ok(()) => RespuestaControl::Ack,
                    Err(mensaje) => RespuestaControl::Error { mensaje },
                },
                None => RespuestaControl::Ack,
            },
            MensajeControl::PedirSync { progreso } => match aplicador_wal {
                Some(aplicador) => {
                    let mapa: std::collections::HashMap<u32, u64> = progreso.into_iter().collect();
                    match aplicador.registros_faltantes(&mapa) {
                        Ok(registros) => RespuestaControl::RegistrosSync { registros },
                        Err(mensaje) => RespuestaControl::Error { mensaje },
                    }
                }
                None => RespuestaControl::RegistrosSync {
                    registros: Vec::new(),
                },
            },
            mensaje => {
                eventos
                    .send(EventoControl::Mensaje(mensaje))
                    .map_err(|_| io::Error::other("El actor de control finalizó"))?;
                RespuestaControl::Ack
            }
        };

        let linea_respuesta = respuesta.a_linea_ndjson().map_err(io::Error::other)?;
        escritor.write_all(linea_respuesta.as_bytes())?;
        escritor.flush()?;
    }
    Ok(())
}
