//! Listener TCP del puerto de control: anillo, heartbeats y operaciones reenviadas.

use crate::cluster::conexion_control::leer_linea;
use crate::cluster::estado_cluster::EstadoCluster;
use crate::cluster::evento_control::EventoControl;
use crate::cluster::mensaje_control::MensajeControl;
use crate::cluster::respuesta_control::RespuestaControl;
use crate::protocolo::{RespuestaServidor, SolicitudCliente};
use crate::red::SesionCliente;
use std::io::{self, BufReader, Write};
use std::net::{SocketAddr, TcpListener, TcpStream, ToSocketAddrs};
use std::sync::mpsc::Sender;
use std::sync::{Arc, PoisonError, RwLock};
use std::thread;

/// Servidor del puerto de control de un nodo, con un hilo por conexión entrante.
///
/// Cada conexión intercambia líneas NDJSON: un [`MensajeControl`] por línea y una
/// [`RespuestaControl`] por cada una.
///
/// - `Eleccion` y `Coordinador` se encolan hacia el actor y se responde `Ack` sin
///   esperar a que los procese, para que dos nodos que se envían mensajes a la vez no
///   se bloqueen entre sí.
/// - `Heartbeat` se responde `Ack` directamente: alcanza con que el proceso conteste.
/// - `Operacion` la resuelve el hilo de la conexión contra la sesión local si la copia
///   publicada dice que el nodo es líder; si no, responde `NoSoyLider`. No pasa por el
///   actor porque una compra puede esperar un cobro largo.
///
/// Las conexiones de control son pocas (una por mensaje del anillo y las de los
/// seguidores hacia el líder), por eso se usa un hilo por conexión en lugar de un pool.
pub struct ServidorControl {
    listener: TcpListener,
    eventos: Sender<EventoControl>,
    estado: Arc<RwLock<EstadoCluster>>,
    sesion: Arc<SesionCliente>,
}

impl ServidorControl {
    /// Abre el listener del puerto de control.
    ///
    /// `eventos` es el canal hacia el actor, `estado` la copia que publica el actor y
    /// `sesion` la que ejecuta las operaciones cuando el nodo es líder.
    pub fn nuevo(
        direccion: impl ToSocketAddrs,
        eventos: Sender<EventoControl>,
        estado: Arc<RwLock<EstadoCluster>>,
        sesion: Arc<SesionCliente>,
    ) -> Result<Self, String> {
        let listener = TcpListener::bind(direccion)
            .map_err(|error| format!("No se pudo abrir el puerto de control: {error}"))?;
        Ok(Self {
            listener,
            eventos,
            estado,
            sesion,
        })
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
            let estado = Arc::clone(&self.estado);
            let sesion = Arc::clone(&self.sesion);
            thread::spawn(move || {
                let _ = atender_conexion(conexion, &eventos, &estado, &sesion);
            });
        }
    }
}

/// Responde cada línea de la conexión hasta que el otro extremo la cierre.
///
/// Si el actor ya terminó, la conexión se cierra sin `Ack`: así el emisor considera
/// caído a este nodo en lugar de seguir confiando en un proceso que ya no elige.
fn atender_conexion(
    conexion: TcpStream,
    eventos: &Sender<EventoControl>,
    estado: &RwLock<EstadoCluster>,
    sesion: &SesionCliente,
) -> io::Result<()> {
    let mut lector = BufReader::new(conexion.try_clone()?);
    let mut escritor = conexion;

    while let Some(linea) = leer_linea(&mut lector)? {
        let respuesta = match MensajeControl::desde_linea_ndjson(&linea) {
            Ok(MensajeControl::Operacion(solicitud)) => {
                atender_operacion(solicitud, estado, sesion)
            }
            Ok(MensajeControl::Heartbeat) => RespuestaControl::Ack,
            Ok(mensaje) => {
                eventos
                    .send(EventoControl::Mensaje(mensaje))
                    .map_err(|_| io::Error::other("El actor de control finalizó"))?;
                RespuestaControl::Ack
            }
            Err(error) => RespuestaControl::Resultado(RespuestaServidor::error(format!(
                "Mensaje de control inválido: {error}"
            ))),
        };
        let linea_respuesta = respuesta.a_linea_ndjson().map_err(io::Error::other)?;
        escritor.write_all(linea_respuesta.as_bytes())?;
        escritor.flush()?;
    }
    Ok(())
}

/// Ejecuta la operación si el nodo es líder según la copia publicada.
///
/// El lock de lectura se suelta antes de ejecutar: el rol puede cambiar mientras la
/// operación corre, y ese caso lo cubre el reintento del seguidor.
fn atender_operacion(
    solicitud: SolicitudCliente,
    estado: &RwLock<EstadoCluster>,
    sesion: &SesionCliente,
) -> RespuestaControl {
    let (es_lider, lider_id) = {
        let copia = estado.read().unwrap_or_else(PoisonError::into_inner);
        (copia.es_lider(), copia.lider)
    };

    if es_lider {
        RespuestaControl::Resultado(sesion.procesar_solicitud(solicitud))
    } else {
        RespuestaControl::NoSoyLider { lider_id }
    }
}
