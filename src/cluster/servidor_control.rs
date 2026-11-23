//! Listener TCP del puerto de control: anillo y heartbeats.

use crate::cluster::conexion_control::leer_linea;
use crate::cluster::evento_control::EventoControl;
use crate::cluster::mensaje_control::MensajeControl;
use crate::cluster::respuesta_control::RespuestaControl;
use std::io::{self, BufReader, Write};
use std::net::{SocketAddr, TcpListener, TcpStream, ToSocketAddrs};
use std::sync::mpsc::Sender;
use std::thread;

/// Servidor del puerto de control de un nodo, con un hilo por conexión entrante.
///
/// Cada conexión intercambia líneas NDJSON: un [`MensajeControl`] por línea y un
/// [`RespuestaControl::Ack`] por cada una.
///
/// - `Eleccion` y `Coordinador` se encolan hacia el actor y se responde `Ack` sin
///   esperar a que los procese, para que dos nodos que se envían mensajes a la vez no
///   se bloqueen entre sí.
/// - `Heartbeat` se responde `Ack` directamente: alcanza con que el proceso conteste.
///
/// Las conexiones de control son pocas (una por mensaje del anillo o por heartbeat),
/// por eso se usa un hilo por conexión en lugar de un pool. Las peticiones de los
/// clientes no pasan por este servidor: las atiende el puerto de clientes.
pub struct ServidorControl {
    listener: TcpListener,
    eventos: Sender<EventoControl>,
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
        Ok(Self { listener, eventos })
    }

    /// Devuelve la dirección local asignada al listener.
    pub fn direccion_local(&self) -> io::Result<SocketAddr> {
        self.listener.local_addr()
    }

    /// Acepta conexiones indefinidamente y atiende cada una en un hilo propio.
    ///
    /// Un error al aceptar una conexión se informa y no detiene al servidor: el puerto
    /// de control es lo que mantiene al nodo dentro del anillo.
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
            thread::spawn(move || {
                let _ = atender_conexion(conexion, &eventos);
            });
        }
    }
}

/// Responde cada línea de la conexión hasta que el otro extremo la cierre.
///
/// Si el actor ya terminó, la conexión se cierra sin `Ack`: así el emisor considera
/// caído a este nodo en lugar de seguir confiando en un proceso que ya no elige.
/// Un mensaje inválido también cierra la conexión, sin `Ack`.
fn atender_conexion(conexion: TcpStream, eventos: &Sender<EventoControl>) -> io::Result<()> {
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
        match mensaje {
            MensajeControl::Heartbeat => {}
            mensaje => {
                eventos
                    .send(EventoControl::Mensaje(mensaje))
                    .map_err(|_| io::Error::other("El actor de control finalizó"))?;
            }
        }
        let linea_respuesta = RespuestaControl::Ack
            .a_linea_ndjson()
            .map_err(io::Error::other)?;
        escritor.write_all(linea_respuesta.as_bytes())?;
        escritor.flush()?;
    }
    Ok(())
}
