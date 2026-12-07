//! Listener TCP del puerto de control: anillo, heartbeats y replicación/catch-up del WAL.

use crate::cluster::aplicador_wal::AplicadorWal;
use crate::cluster::conexion_control::leer_linea;
use crate::cluster::evento_control::EventoControl;
use crate::cluster::mensaje_control::MensajeControl;
use crate::cluster::respuesta_control::RespuestaControl;
use crate::constantes::{
    MAX_CONEXIONES_CONTROL, TIMEOUT_INACTIVIDAD_CONTROL_SEGUNDOS, TIMEOUT_REPLICACION_MS_DEFAULT,
};
use std::io::{self, BufReader, Write};
use std::net::{SocketAddr, TcpListener, TcpStream, ToSocketAddrs};
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc::Sender;
use std::sync::Arc;
use std::thread;
use std::time::Duration;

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
    conexiones_activas: Arc<AtomicUsize>,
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
            conexiones_activas: Arc::new(AtomicUsize::new(0)),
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

    /// Acepta conexiones indefinidamente y atiende cada una en un hilo propio, acotando la
    /// concurrencia a un máximo de `128` conexiones simultáneas.
    pub fn servir(&self) {
        for conexion in self.listener.incoming() {
            let conexion = match conexion {
                Ok(conexion) => conexion,
                Err(error) => {
                    eprintln!("[CONTROL] No se pudo aceptar una conexión: {error}");
                    continue;
                }
            };
            let previas = self.conexiones_activas.fetch_add(1, Ordering::AcqRel);
            if previas >= MAX_CONEXIONES_CONTROL {
                self.conexiones_activas.fetch_sub(1, Ordering::AcqRel);
                eprintln!(
                    "[CONTROL] Límite de conexiones simultáneas alcanzado; conexión rechazada"
                );
                continue;
            }
            let eventos = self.eventos.clone();
            let aplicador = self.aplicador_wal.clone();
            let activas = Arc::clone(&self.conexiones_activas);
            if thread::Builder::new()
                .spawn(move || {
                    let _ = catch_unwind(AssertUnwindSafe(|| {
                        let _ = atender_conexion(conexion, &eventos, aplicador.as_deref());
                    }));
                    activas.fetch_sub(1, Ordering::AcqRel);
                })
                .is_err()
            {
                self.conexiones_activas.fetch_sub(1, Ordering::AcqRel);
            }
        }
    }
}

/// Responde cada línea de la conexión hasta que el otro extremo la cierre.
fn atender_conexion(
    conexion: TcpStream,
    eventos: &Sender<EventoControl>,
    aplicador_wal: Option<&dyn AplicadorWal>,
) -> io::Result<()> {
    let timeout_lectura = Duration::from_secs(TIMEOUT_INACTIVIDAD_CONTROL_SEGUNDOS);
    let timeout_escritura = Duration::from_millis(TIMEOUT_REPLICACION_MS_DEFAULT.saturating_mul(4));
    let _ = conexion.set_nodelay(true);
    let _ = conexion.set_read_timeout(Some(timeout_lectura));
    let _ = conexion.set_write_timeout(Some(timeout_escritura));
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
            MensajeControl::SyncWal {
                registro,
                commit_seq,
            } => match aplicador_wal {
                Some(aplicador) => match aplicador.aplicar_sync_con_commit(&registro, commit_seq) {
                    Ok(()) => RespuestaControl::Ack,
                    Err(mensaje) => RespuestaControl::Error { mensaje },
                },
                None => RespuestaControl::Error {
                    mensaje: String::from("Nodo sin aplicador WAL configurado"),
                },
            },
            MensajeControl::SyncWalLote {
                registros,
                commit_seq,
            } => match aplicador_wal {
                Some(aplicador) => {
                    match aplicador.aplicar_lote_sync_con_commit(&registros, commit_seq) {
                        Ok(()) => RespuestaControl::Ack,
                        Err(mensaje) => RespuestaControl::Error { mensaje },
                    }
                }
                None => RespuestaControl::Error {
                    mensaje: String::from("Nodo sin aplicador WAL configurado"),
                },
            },
            MensajeControl::AvanzarCommit {
                evento_id,
                epoca,
                commit_seq,
            } => match aplicador_wal {
                Some(aplicador) => match aplicador.avanzar_commit(evento_id, epoca, commit_seq) {
                    Ok(()) => RespuestaControl::Ack,
                    Err(mensaje) => RespuestaControl::Error { mensaje },
                },
                None => RespuestaControl::Error {
                    mensaje: String::from("Nodo sin aplicador WAL configurado"),
                },
            },
            MensajeControl::PedirSync {
                progreso,
                epocas,
                eventos_filtro,
            } => match aplicador_wal {
                Some(aplicador) => {
                    let mapa: std::collections::HashMap<u32, u64> = progreso.into_iter().collect();
                    let mapa_epocas: std::collections::HashMap<u32, u64> =
                        epocas.into_iter().collect();
                    match aplicador.detectar_divergencia(&mapa, &mapa_epocas) {
                        Ok(Some((evento_id, commit_seq))) => RespuestaControl::Divergencia {
                            evento_id,
                            commit_seq,
                        },
                        Ok(None) => match aplicador
                            .registros_faltantes_filtrados(&mapa, eventos_filtro.as_deref())
                        {
                            Ok(registros) => {
                                let commits = match eventos_filtro.as_deref() {
                                    Some(filtro) => aplicador
                                        .commits_locales()
                                        .into_iter()
                                        .filter(|(ev, _)| filtro.contains(ev))
                                        .collect(),
                                    None => aplicador.commits_locales(),
                                };
                                RespuestaControl::RegistrosSync { registros, commits }
                            }
                            Err(mensaje) => RespuestaControl::Error { mensaje },
                        },
                        Err(mensaje) => RespuestaControl::Error { mensaje },
                    }
                }
                None => RespuestaControl::RegistrosSync {
                    registros: Vec::new(),
                    commits: Vec::new(),
                },
            },
            MensajeControl::PedirResumen { eventos, ahora } => match aplicador_wal {
                Some(aplicador) => match aplicador.resumenes_eventos(&eventos, ahora) {
                    Ok(resumenes) => RespuestaControl::ResumenesEventos { resumenes },
                    Err(mensaje) => RespuestaControl::Error { mensaje },
                },
                None => RespuestaControl::ResumenesEventos {
                    resumenes: Vec::new(),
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
