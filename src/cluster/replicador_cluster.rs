//! Replicador semi-sincrónico del WAL por grupo de shard con propagación de `commit_seq`.

use crate::cluster::conexion_control::{conectar, leer_linea};
use crate::cluster::mensaje_control::MensajeControl;
use crate::cluster::nodo_par::NodoPar;
use crate::cluster::respuesta_control::RespuestaControl;
use crate::cluster::trabajo_replicacion::TrabajoReplicacion;
use crate::cluster::ubicacion_shard::UbicacionShard;
use crate::constantes::{CAPACIDAD_COLA_REPLICACION_PAR, TIMEOUT_REPLICACION_MS_DEFAULT};
use crate::persistencia::{ErrorPersistencia, RegistroWalEvento, ReplicadorWal};
use std::collections::HashMap;
use std::io::{self, BufReader, Write};
use std::net::TcpStream;
use std::sync::mpsc::{self, Receiver, SyncSender, TrySendError};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

/// Envía cada [`RegistroWalEvento`] del líder hacia las réplicas de su grupo y exige quórum.
///
/// # Política de Quórum y Sharding ( + )
/// - Sin sharding: replica a todos los pares del cluster y exige `N / 2` ACKs remotos.
/// - Con sharding ([`con_sharding`](Self::con_sharding)): replica únicamente a los pares del
///   grupo del evento (`UbicacionShard::pares_replicacion(evento_id, id_propio)`) y exige
///   `R_efectivo / 2` ACKs remotos (quórum `R_efectivo / 2 + 1` incluyendo al líder).
/// - Cada par tiene un único hilo worker con conexión TCP persistente y cola acotada (`256`).
///   Si la cola está momentáneamente llena, se reintenta brevemente hasta el deadline en lugar
///   de contar al par como caído de inmediato (corrige ).
pub struct ReplicadorCluster {
    id_propio: u32,
    canales_por_nodo: HashMap<u32, SyncSender<TrabajoReplicacion>>,
    acks_requeridos: usize,
    ubicacion: Option<UbicacionShard>,
    timeout: Duration,
}

impl ReplicadorCluster {
    /// Crea un replicador con quórum de mayoría (`nodos.len / 2` ACKs de followers) y
    /// lanza un worker con conexión persistente por cada par remoto.
    pub fn desde_nodos(id_propio: u32, nodos: &[NodoPar]) -> Self {
        let mut canales_por_nodo = HashMap::new();
        for nodo in nodos.iter().filter(|nodo| nodo.id != id_propio) {
            let (tx, rx) = mpsc::sync_channel(CAPACIDAD_COLA_REPLICACION_PAR);
            let direccion = nodo.direccion_cluster();
            thread::spawn(move || ejecutar_worker_par(direccion, rx));
            canales_por_nodo.insert(nodo.id, tx);
        }
        let acks_requeridos = nodos.len() / 2;
        Self {
            id_propio,
            canales_por_nodo,
            acks_requeridos,
            ubicacion: None,
            timeout: Duration::from_millis(TIMEOUT_REPLICACION_MS_DEFAULT),
        }
    }

    /// Activa el sharding por evento: cada escritura se replica solo al grupo de réplicas
    /// del evento con quórum `R_efectivo / 2 + 1`.
    pub fn con_sharding(mut self, ubicacion: UbicacionShard) -> Self {
        self.acks_requeridos = ubicacion.acks_requeridos_grupo();
        self.ubicacion = Some(ubicacion);
        self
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

    /// Canales destino para `evento_id` (grupo del shard si hay sharding, o todos los pares).
    fn canales_para_evento(&self, evento_id: u32) -> Vec<&SyncSender<TrabajoReplicacion>> {
        match &self.ubicacion {
            Some(ubicacion) => ubicacion
                .pares_replicacion(evento_id, self.id_propio)
                .into_iter()
                .filter_map(|id| self.canales_por_nodo.get(&id))
                .collect(),
            None => self.canales_por_nodo.values().collect(),
        }
    }
}

impl ReplicadorWal for ReplicadorCluster {
    fn replicar(&self, registro: &RegistroWalEvento) -> Result<(), ErrorPersistencia> {
        self.replicar_con_commit(registro, registro.seq.saturating_sub(1))
    }

    fn replicar_con_commit(
        &self,
        registro: &RegistroWalEvento,
        commit_seq: u64,
    ) -> Result<(), ErrorPersistencia> {
        if self.acks_requeridos == 0 {
            return Ok(());
        }
        let destinos = self.canales_para_evento(registro.evento_id);
        let total_pares = destinos.len();
        if total_pares < self.acks_requeridos {
            return Err(ErrorPersistencia::Recuperacion(format!(
                "Sin suficientes pares para quórum (requeridos {}, disponibles {total_pares})",
                self.acks_requeridos
            )));
        }

        let mensaje = MensajeControl::SyncWal {
            registro: registro.clone(),
            commit_seq,
        };
        let linea_raw = mensaje
            .a_linea_ndjson()
            .map_err(|e| ErrorPersistencia::Serializacion(e.to_string()))?;
        let linea = Arc::new(linea_raw);

        let (tx, rx) = mpsc::channel();
        let timeout = self.timeout;
        let limite = Instant::now() + timeout;
        let mut confirmados = 0usize;
        let mut respondidos = 0usize;

        for canal in destinos {
            let trabajo = TrabajoReplicacion {
                linea: Arc::clone(&linea),
                respuesta: tx.clone(),
                timeout,
                limite,
            };
            if !encolar_hasta_limite(canal, trabajo, limite) {
                respondidos += 1;
            }
        }
        drop(tx);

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

    fn anunciar_commit(&self, evento_id: u32, epoca: u64, commit_seq: u64) {
        let destinos = self.canales_para_evento(evento_id);
        if destinos.is_empty() {
            return;
        }
        let Ok(linea_raw) = (MensajeControl::AvanzarCommit {
            evento_id,
            epoca,
            commit_seq,
        })
        .a_linea_ndjson() else {
            return;
        };
        let linea = Arc::new(linea_raw);
        let (tx, _rx) = mpsc::channel();
        let timeout = self.timeout;
        let limite = Instant::now() + timeout;
        for canal in destinos {
            let trabajo = TrabajoReplicacion {
                linea: Arc::clone(&linea),
                respuesta: tx.clone(),
                timeout,
                limite,
            };
            let _ = canal.try_send(trabajo);
        }
    }
}

/// Intenta encolar `trabajo` en `canal`, tolerando saturación transitoria hasta `limite` (corrige ).
fn encolar_hasta_limite(
    canal: &SyncSender<TrabajoReplicacion>,
    mut trabajo: TrabajoReplicacion,
    limite: Instant,
) -> bool {
    loop {
        match canal.try_send(trabajo) {
            Ok(()) => return true,
            Err(TrySendError::Disconnected(_)) => return false,
            Err(TrySendError::Full(devuelto)) => {
                let restante = limite.saturating_duration_since(Instant::now());
                if restante.is_zero() {
                    return false;
                }
                trabajo = devuelto;
                thread::sleep(Duration::from_millis(1).min(restante));
            }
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

/// Intenta enviar sobre la conexión persistente. Un rechazo de aplicación (`Ok(false)`) mantiene
/// abierto el socket sano; solo un error de transporte (`Err`) dispara reconexión y reintento.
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
