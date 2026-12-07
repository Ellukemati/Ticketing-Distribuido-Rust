//! Replicador semi-sincrónico del WAL por grupo de shard con orden estricto por evento,
//! *batching* (`SyncWalLote`) y propagación coalesceada de `commit_seq`.

use crate::cluster::conexion_control::{conectar, leer_linea};
use crate::cluster::coordinador_orden_replicacion::CoordinadorOrdenReplicacion;
use crate::cluster::mensaje_control::MensajeControl;
use crate::cluster::nodo_par::NodoPar;
use crate::cluster::respuesta_control::RespuestaControl;
use crate::cluster::tipo_trabajo_replicacion::TipoTrabajoReplicacion;
use crate::cluster::trabajo_replicacion::TrabajoReplicacion;
use crate::cluster::ubicacion_shard::UbicacionShard;
use crate::constantes::{
    CAPACIDAD_COLA_REPLICACION_PAR, MAX_REGISTROS_SYNC_LOTE, TIMEOUT_REPLICACION_MS_DEFAULT,
};
use crate::persistencia::{ErrorPersistencia, RegistroWalEvento, ReplicadorWal};
use std::collections::HashMap;
use std::io::{self, BufReader, Write};
use std::net::TcpStream;
use std::sync::mpsc::{self, Receiver, SyncSender};
use std::thread;
use std::time::{Duration, Instant};

/// Conexión TCP persistente con su `BufReader` reutilizable (evita alocar 8 KiB por mensaje).
type ConexionPersistente = (TcpStream, BufReader<TcpStream>);

/// Envía cada [`RegistroWalEvento`] del líder hacia las réplicas de su grupo y exige quórum.
///
/// # Política de Quórum, Orden y Sharding
/// - Sin sharding: replica a todos los pares del cluster y exige `N / 2` ACKs remotos.
/// - Con sharding ([`con_sharding`](Self::con_sharding)): replica únicamente a los pares del
///   grupo del evento (`UbicacionShard::pares_replicacion(evento_id, id_propio)`) y exige
///   `R_efectivo / 2` ACKs remotos (quórum `R_efectivo / 2 + 1` incluyendo al líder).
/// - **Orden estricto por evento:** `CoordinadorOrdenReplicacion` encola los trabajos en los
///   canales de los pares siguiendo el `turno` monotónico asignado por `EscritorWal`, sin retener
///   nunca un lock durante I/O.
/// - **Batching y no bloqueo por par caído:** cada par tiene un único hilo worker con conexión
///   TCP persistente; el envío usa `try_send` sobre todos los pares para que un par caído con
///   cola llena jamás bloquee al par sano, y el worker agrupa hasta 64 `SyncWal` contiguos del
///   mismo evento en un único `SyncWalLote` (1 RTT + 1 `fsync` en la réplica).
pub struct ReplicadorCluster {
    id_propio: u32,
    canales_por_nodo: HashMap<u32, SyncSender<TrabajoReplicacion>>,
    coordinador_orden: CoordinadorOrdenReplicacion,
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
            coordinador_orden: CoordinadorOrdenReplicacion::nuevo(),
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

    /// Canales destino clonados para `evento_id` (grupo del shard si hay sharding, o todos los pares).
    fn canales_para_evento(&self, evento_id: u32) -> Vec<SyncSender<TrabajoReplicacion>> {
        match &self.ubicacion {
            Some(ubicacion) => ubicacion
                .pares_replicacion(evento_id, self.id_propio)
                .into_iter()
                .filter_map(|id| self.canales_por_nodo.get(&id).cloned())
                .collect(),
            None => self.canales_por_nodo.values().cloned().collect(),
        }
    }

    /// Ejecuta la replicación del registro, opcionalmente pasando por el coordinador de turnos
    /// para garantizar orden estricto de `seq` bajo concurrencia.
    fn replicar_interno(
        &self,
        registro: &RegistroWalEvento,
        commit_seq: u64,
        turno: Option<u64>,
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

        let (tx, rx) = mpsc::channel();
        let timeout = self.timeout;
        let limite = Instant::now() + timeout;
        let tipo = TipoTrabajoReplicacion::SyncWal {
            registro: registro.clone(),
            commit_seq,
        };

        let encolar = move || {
            for canal in destinos {
                let trabajo = TrabajoReplicacion {
                    tipo: tipo.clone(),
                    respuesta: Some(tx.clone()),
                    timeout,
                    limite,
                };
                if canal.try_send(trabajo).is_err() {
                    let _ = tx.send(false);
                }
            }
        };

        match turno {
            Some(t) => self
                .coordinador_orden
                .despachar_en_orden(registro.evento_id, t, encolar),
            None => encolar(),
        }

        let mut confirmados = 0usize;
        let mut respondidos = 0usize;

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

impl ReplicadorWal for ReplicadorCluster {
    fn replicar(&self, registro: &RegistroWalEvento) -> Result<(), ErrorPersistencia> {
        self.replicar_con_commit(registro, registro.seq.saturating_sub(1))
    }

    fn replicar_con_commit(
        &self,
        registro: &RegistroWalEvento,
        commit_seq: u64,
    ) -> Result<(), ErrorPersistencia> {
        self.replicar_interno(registro, commit_seq, None)
    }

    fn replicar_con_orden(
        &self,
        registro: &RegistroWalEvento,
        commit_seq: u64,
        turno: u64,
    ) -> Result<(), ErrorPersistencia> {
        self.replicar_interno(registro, commit_seq, Some(turno))
    }

    fn anunciar_commit(&self, evento_id: u32, epoca: u64, commit_seq: u64) {
        let destinos = self.canales_para_evento(evento_id);
        if destinos.is_empty() {
            return;
        }
        let timeout = self.timeout;
        let limite = Instant::now() + timeout;
        let tipo = TipoTrabajoReplicacion::AvanzarCommit {
            evento_id,
            epoca,
            commit_seq,
        };
        for canal in destinos {
            let trabajo = TrabajoReplicacion {
                tipo: tipo.clone(),
                respuesta: None,
                timeout,
                limite,
            };
            let _ = canal.try_send(trabajo);
        }
    }
}

/// Bucle del worker dedicado a un Follower: mantiene una conexión TCP persistente con `BufReader`
/// reutilizable, agrupa hasta 64 `SyncWal` contiguos del mismo evento en `SyncWalLote`,
/// coalesce `AvanzarCommit` redundantes y descarta trabajos vencidos.
fn ejecutar_worker_par(direccion: String, rx: Receiver<TrabajoReplicacion>) {
    let mut conexion: Option<ConexionPersistente> = None;
    let mut pendiente: Option<TrabajoReplicacion> = None;

    loop {
        let primero = match pendiente.take() {
            Some(t) => t,
            None => match rx.recv() {
                Ok(t) => t,
                Err(_) => break,
            },
        };

        let ahora = Instant::now();
        let restante_primero = primero.limite.saturating_duration_since(ahora);
        if restante_primero.is_zero() {
            notificar_respuesta(primero.respuesta, false);
            continue;
        }

        match primero.tipo {
            TipoTrabajoReplicacion::SyncWal {
                registro,
                commit_seq,
            } => {
                let evento_id = registro.evento_id;
                let mut registros = vec![registro];
                let mut commit_max = commit_seq;
                let mut respuestas = vec![primero.respuesta];
                let mut timeout_lote = restante_primero.min(primero.timeout);

                while registros.len() < MAX_REGISTROS_SYNC_LOTE {
                    match rx.try_recv() {
                        Ok(sig) => {
                            let rest = sig.limite.saturating_duration_since(Instant::now());
                            if rest.is_zero() {
                                notificar_respuesta(sig.respuesta, false);
                                continue;
                            }
                            match &sig.tipo {
                                TipoTrabajoReplicacion::SyncWal { registro: r, .. }
                                    if r.evento_id == evento_id =>
                                {
                                    if let TipoTrabajoReplicacion::SyncWal {
                                        registro: r,
                                        commit_seq: c,
                                    } = sig.tipo
                                    {
                                        registros.push(r);
                                        commit_max = commit_max.max(c);
                                        timeout_lote = timeout_lote.max(rest.min(sig.timeout));
                                        respuestas.push(sig.respuesta);
                                    }
                                }
                                _ => {
                                    pendiente = Some(sig);
                                    break;
                                }
                            }
                        }
                        Err(_) => break,
                    }
                }

                let mensaje = if registros.len() == 1 {
                    MensajeControl::SyncWal {
                        registro: registros.remove(0),
                        commit_seq: commit_max,
                    }
                } else {
                    MensajeControl::SyncWalLote {
                        registros,
                        commit_seq: commit_max,
                    }
                };

                let ok = match mensaje.a_linea_ndjson() {
                    Ok(linea) => {
                        enviar_con_reconexion(&mut conexion, &direccion, &linea, timeout_lote)
                    }
                    Err(_) => false,
                };
                for resp in respuestas {
                    notificar_respuesta(resp, ok);
                }
            }
            TipoTrabajoReplicacion::AvanzarCommit {
                evento_id,
                mut epoca,
                mut commit_seq,
            } => {
                let mut timeout_envio = restante_primero.min(primero.timeout);
                let mut respuestas = vec![primero.respuesta];

                while let Ok(sig) = rx.try_recv() {
                    let rest = sig.limite.saturating_duration_since(Instant::now());
                    if rest.is_zero() {
                        notificar_respuesta(sig.respuesta, false);
                        continue;
                    }
                    match sig.tipo {
                        TipoTrabajoReplicacion::AvanzarCommit {
                            evento_id: ev,
                            epoca: ep,
                            commit_seq: c,
                        } if ev == evento_id => {
                            if ep > epoca || (ep == epoca && c > commit_seq) {
                                epoca = ep;
                                commit_seq = c;
                            }
                            timeout_envio = timeout_envio.max(rest.min(sig.timeout));
                            respuestas.push(sig.respuesta);
                        }
                        _ => {
                            pendiente = Some(sig);
                            break;
                        }
                    }
                }

                let mensaje = MensajeControl::AvanzarCommit {
                    evento_id,
                    epoca,
                    commit_seq,
                };
                let ok = match mensaje.a_linea_ndjson() {
                    Ok(linea) => {
                        enviar_con_reconexion(&mut conexion, &direccion, &linea, timeout_envio)
                    }
                    Err(_) => false,
                };
                for resp in respuestas {
                    notificar_respuesta(resp, ok);
                }
            }
        }
    }
}

/// Envía el resultado booleano al canal de respuesta si el llamador lo espera.
fn notificar_respuesta(respuesta: Option<mpsc::Sender<bool>>, ok: bool) {
    if let Some(tx) = respuesta {
        let _ = tx.send(ok);
    }
}

/// Intenta enviar sobre la conexión persistente. Un rechazo de aplicación (`Ok(false)`) mantiene
/// abierto el socket sano; solo un error de transporte (`Err`) dispara reconexión y reintento.
fn enviar_con_reconexion(
    conexion: &mut Option<ConexionPersistente>,
    direccion: &str,
    linea: &str,
    timeout: Duration,
) -> bool {
    if let Some((stream, lector)) = conexion.as_mut() {
        match enviar_y_esperar_ack_en_stream(stream, lector, linea, timeout) {
            Ok(confirmado) => return confirmado,
            Err(_) => *conexion = None,
        }
    }

    let Ok(mut nueva) = conectar(direccion, timeout) else {
        return false;
    };
    let _ = nueva.set_nodelay(true);
    let Ok(clon_lectura) = nueva.try_clone() else {
        return false;
    };
    let mut lector = BufReader::new(clon_lectura);
    match enviar_y_esperar_ack_en_stream(&mut nueva, &mut lector, linea, timeout) {
        Ok(confirmado) => {
            *conexion = Some((nueva, lector));
            confirmado
        }
        Err(_) => false,
    }
}

/// Escribe una línea NDJSON en `stream` y lee la respuesta con `lector`: `Ok(true)` si fue `Ack`,
/// `Ok(false)` si el par respondió `RespuestaControl::Error` sobre un socket sano, o `Err`
/// ante error de transporte / EOF / respuesta ilegible.
fn enviar_y_esperar_ack_en_stream(
    stream: &mut TcpStream,
    lector: &mut BufReader<TcpStream>,
    linea: &str,
    timeout: Duration,
) -> io::Result<bool> {
    stream.set_read_timeout(Some(timeout))?;
    stream.set_write_timeout(Some(timeout))?;
    stream.write_all(linea.as_bytes())?;
    stream.flush()?;

    let respuesta = leer_linea(lector)?;
    match respuesta.map(|l| RespuestaControl::desde_linea_ndjson(&l)) {
        Some(Ok(RespuestaControl::Ack)) => Ok(true),
        Some(Ok(RespuestaControl::Error { .. })) => Ok(false),
        otra => Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("Respuesta de control inesperada: {otra:?}"),
        )),
    }
}
