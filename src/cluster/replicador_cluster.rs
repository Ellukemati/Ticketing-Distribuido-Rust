//! Replicador semi-sincrónico del WAL con quórum de mayoría y conexiones persistentes por par.

use crate::cluster::conexion_control::{conectar, leer_linea};
use crate::cluster::nodo_par::NodoPar;
use crate::cluster::respuesta_control::RespuestaControl;
use crate::cluster::trabajo_replicacion::TrabajoReplicacion;
use crate::constantes::{CAPACIDAD_COLA_REPLICACION_PAR, TIMEOUT_REPLICACION_MS_DEFAULT};
use crate::persistencia::{ErrorPersistencia, RegistroWalEvento, ReplicadorWal};
use std::io::{self, BufReader, Write};
use std::net::TcpStream;
use std::sync::mpsc::{self, Receiver, SyncSender};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

/// Envía cada [`RegistroWalEvento`] del Líder a los demás miembros y exige quórum de mayoría.
///
/// # Política de Quórum y Conexiones Persistentes
/// Para un cluster de $N$ nodos configurados, el quórum de mayoría es $\lfloor N/2 \rfloor + 1$.
/// Como el Líder ya persistió el registro en su WAL local, necesita al menos
/// `acks_requeridos = N / 2` ACKs de followers:
/// - $N = 1$: 0 ACKs
/// - $N = 2$: 1 ACK (2 de 2)
/// - $N = 3$: 1 ACK (2 de 3; tolera 1 caída)
/// - $N = 5$: 2 ACKs (3 de 5; tolera 2 caídas)
///
/// Cada par cuenta con un único hilo worker y una conexión TCP persistente con reconexión
/// automática, alimentado por un `SyncSender` acotado (`64`). Esto evita
/// crear hilos por escritura, amortiza el handshake TCP y retorna apenas se alcanza el quórum
/// sin esperar el timeout de un par lento o caído.
pub struct ReplicadorCluster {
    canales_pares: Vec<SyncSender<TrabajoReplicacion>>,
    acks_requeridos: usize,
    timeout: Duration,
}

impl ReplicadorCluster {
    /// Crea un replicador con quórum de mayoría (`nodos.len() / 2` ACKs de followers) y
    /// lanza un worker con conexión persistente por cada par remoto.
    pub fn desde_nodos(id_propio: u32, nodos: &[NodoPar]) -> Self {
        let mut canales_pares = Vec::new();
        for nodo in nodos.iter().filter(|nodo| nodo.id != id_propio) {
            let (tx, rx) = mpsc::sync_channel(CAPACIDAD_COLA_REPLICACION_PAR);
            let direccion = nodo.direccion_cluster();
            thread::spawn(move || ejecutar_worker_par(direccion, rx));
            canales_pares.push(tx);
        }
        let acks_requeridos = nodos.len() / 2;
        Self {
            canales_pares,
            acks_requeridos,
            timeout: Duration::from_millis(TIMEOUT_REPLICACION_MS_DEFAULT),
        }
    }

    /// Ajusta el timeout máximo de espera por cada réplica.
    pub fn con_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }

    /// Cantidad de ACKs de followers requeridos para considerar replicada una mutación.
    pub fn acks_requeridos(&self) -> usize {
        self.acks_requeridos
    }
}

impl ReplicadorWal for ReplicadorCluster {
    fn replicar(&self, registro: &RegistroWalEvento) -> Result<(), ErrorPersistencia> {
        if self.acks_requeridos == 0 {
            return Ok(());
        }
        let total_pares = self.canales_pares.len();
        if total_pares < self.acks_requeridos {
            return Err(ErrorPersistencia::Recuperacion(format!(
                "Sin suficientes pares para quórum (requeridos {}, disponibles {total_pares})",
                self.acks_requeridos
            )));
        }

        // Serializamos referenciando `registro` sin clonarlo.
        let mut linea_raw = serde_json::to_string(&serde_json::json!({
            "control": "SyncWal",
            "registro": registro,
        }))
        .map_err(|e| ErrorPersistencia::Serializacion(e.to_string()))?;
        linea_raw.push('\n');
        let linea = Arc::new(linea_raw);

        let (tx, rx) = mpsc::channel();
        let timeout = self.timeout;
        let limite = Instant::now() + timeout;
        let mut confirmados = 0usize;
        let mut respondidos = 0usize;

        for canal in &self.canales_pares {
            let trabajo = TrabajoReplicacion {
                linea: Arc::clone(&linea),
                respuesta: tx.clone(),
                timeout,
                limite,
            };
            if canal.try_send(trabajo).is_err() {
                // Cola llena o worker cerrado: el par no podrá responder a tiempo.
                respondidos += 1;
            }
        }
        drop(tx);

        // Retornamos apenas se alcanza el quórum requerido (o es imposible alcanzarlo) sin
        // quedar bloqueados esperando el timeout de un follower lento o colgado.
        while confirmados < self.acks_requeridos && respondidos < total_pares {
            let posibles_restantes = total_pares - respondidos;
            if confirmados + posibles_restantes < self.acks_requeridos {
                break;
            }
            let restante = limite.saturating_duration_since(Instant::now());
            if restante.is_zero() {
                break;
            }
            match rx.recv_timeout(restante) {
                Ok(true) => {
                    confirmados += 1;
                    respondidos += 1;
                }
                Ok(false) => {
                    respondidos += 1;
                }
                Err(_) => break,
            }
        }

        if confirmados >= self.acks_requeridos {
            Ok(())
        } else {
            Err(ErrorPersistencia::Recuperacion(format!(
                "Quórum de replicación no alcanzado para evento #{} seq {}: {confirmados}/{} ACKs",
                registro.evento_id, registro.seq, self.acks_requeridos
            )))
        }
    }
}

/// Bucle del worker dedicado a un Follower: mantiene una conexión TCP persistente, descarta
/// trabajos cuyo deadline ya venció y reconecta automáticamente solo ante errores de transporte.
fn ejecutar_worker_par(direccion: String, rx: Receiver<TrabajoReplicacion>) {
    let mut conexion: Option<TcpStream> = None;
    while let Ok(trabajo) = rx.recv() {
        let restante = trabajo.limite.saturating_duration_since(Instant::now());
        if restante.is_zero() {
            let _ = trabajo.respuesta.send(false);
            continue;
        }
        let ok = enviar_con_reconexion(
            &mut conexion,
            &direccion,
            &trabajo.linea,
            restante.min(trabajo.timeout),
        );
        let _ = trabajo.respuesta.send(ok);
    }
}

/// Intenta enviar sobre la conexión persistente. Un rechazo de aplicación (`Ok(false)`, por
/// ejemplo `SecuenciaInvalida`) mantiene abierto el socket sano; solo un error de transporte
/// (`Err`) dispara reconexión y un único reintento.
fn enviar_con_reconexion(
    conexion: &mut Option<TcpStream>,
    direccion: &str,
    linea: &str,
    timeout: Duration,
) -> bool {
    if let Some(stream) = conexion.as_mut() {
        match enviar_y_esperar_ack_en_stream(stream, linea, timeout) {
            Ok(confirmado) => return confirmado,
            Err(_) => *conexion = None,
        }
    }

    let Ok(mut nueva) = conectar(direccion, timeout) else {
        return false;
    };
    let _ = nueva.set_nodelay(true);
    match enviar_y_esperar_ack_en_stream(&mut nueva, linea, timeout) {
        Ok(confirmado) => {
            *conexion = Some(nueva);
            confirmado
        }
        Err(_) => false,
    }
}

/// Escribe una línea NDJSON en `stream` y lee la respuesta: `Ok(true)` si fue `Ack`,
/// `Ok(false)` si el par respondió `RespuestaControl::Error` sobre un socket sano, o `Err`
/// ante error de transporte / EOF / respuesta ilegible.
fn enviar_y_esperar_ack_en_stream(
    stream: &mut TcpStream,
    linea: &str,
    timeout: Duration,
) -> io::Result<bool> {
    stream.set_read_timeout(Some(timeout))?;
    stream.set_write_timeout(Some(timeout))?;
    stream.write_all(linea.as_bytes())?;
    stream.flush()?;

    let respuesta = leer_linea(&mut BufReader::new(&*stream))?;
    match respuesta.map(|l| RespuestaControl::desde_linea_ndjson(&l)) {
        Some(Ok(RespuestaControl::Ack)) => Ok(true),
        Some(Ok(RespuestaControl::Error { .. })) => Ok(false),
        otra => Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("Respuesta de control inesperada: {otra:?}"),
        )),
    }
}
