//! Actor escritor del Sharded WAL con *group commit* (sin `Mutex` sobre archivos WAL).

use crate::persistencia::error_persistencia::ErrorPersistencia;
use crate::persistencia::registro_wal_evento::RegistroWalEvento;
use crate::persistencia::solicitud_escritura::SolicitudEscritura;
use crate::persistencia::tipo_operacion_wal::TipoOperacionWal;
use crate::persistencia::wal_evento::WalEvento;
use std::collections::{BTreeMap, HashMap};
use std::path::PathBuf;
use std::sync::mpsc::{self, Receiver, Sender};
use std::thread;
use std::time::Duration;

/// Máximo de escrituras locales agrupadas en una sola pasada de *group commit*.
const MAX_LOTE_GROUP_COMMIT: usize = 64;

/// Manejador clonable del actor único dueño de todos los [`WalEvento`] en disco.
///
/// # Propiedades de concurrencia
/// - Los archivos [`WalEvento`] viven exclusivamente dentro del hilo del actor: ningún otro hilo
///   comparte un `Mutex<WalEvento>`, y las lecturas de [`GestorWal`](crate::persistencia::GestorWal)
///   van directo al archivo en streaming sin esperar al `fsync`.
/// - **Group commit:** cuando llegan varias escrituras concurrentes, el actor drena las pendientes
///   con `try_recv`, agrupa por `evento_id`, asigna `seq` consecutivos y realiza un único
///   `write_all` + `sync_data` por evento en el lote.
/// - **Fail-stop ante fallo de disco:** si un `write_all` o `sync_data` falla, se devuelve el error
///   a los solicitantes del lote sin intentar rollbacks manuales sobre disco corrupto.
#[derive(Clone)]
pub struct EscritorWal {
    tx: Sender<SolicitudEscritura>,
}

impl EscritorWal {
    /// Inicia el hilo actor escritor sobre `directorio`.
    pub fn iniciar(directorio: PathBuf, sincronizar_disco: bool) -> Self {
        Self::iniciar_con_demora(directorio, sincronizar_disco, Duration::ZERO)
    }

    /// Inicia el hilo actor escritor con una demora artificial de `fsync` (útil para tests de
    /// disco lento que prueban que la RAM no queda bloqueada durante I/O).
    pub fn iniciar_con_demora(
        directorio: PathBuf,
        sincronizar_disco: bool,
        demora_fsync: Duration,
    ) -> Self {
        let (tx, rx) = mpsc::channel();
        thread::spawn(move || {
            ejecutar_actor(directorio, sincronizar_disco, demora_fsync, rx);
        });
        Self { tx }
    }

    /// Encola una escritura local y espera su persistencia durable en disco, devolviendo
    /// `(registro_persistido, commit_seq_previo, turno_local)`.
    pub fn escribir_local(
        &self,
        evento_id: u32,
        timestamp: u64,
        transaccion_id: String,
        tipo: TipoOperacionWal,
    ) -> Result<(RegistroWalEvento, u64, u64), ErrorPersistencia> {
        let (tx_resp, rx_resp) = mpsc::channel();
        self.tx
            .send(SolicitudEscritura::EscribirLocal {
                evento_id,
                timestamp,
                transaccion_id,
                tipo,
                respuesta: tx_resp,
            })
            .map_err(|_| {
                ErrorPersistencia::Recuperacion(String::from("Actor EscritorWal detenido"))
            })?;
        rx_resp.recv().map_err(|_| {
            ErrorPersistencia::Recuperacion(String::from("Actor EscritorWal cerrado"))
        })?
    }

    /// Persiste un registro replicado (*push* `SyncWal`, con *fencing* estricto y `(seq, epoca)`),
    /// devolviendo si se persistió un cambio nuevo en disco y los registros recién comprometidos
    /// (`seq <= commit_seq_lider`) listos para aplicar en RAM.
    pub fn aplicar_replicado(
        &self,
        registro: RegistroWalEvento,
        commit_seq_lider: u64,
    ) -> Result<(bool, Vec<RegistroWalEvento>), ErrorPersistencia> {
        self.aplicar_replicado_con_modo(registro, commit_seq_lider, false)
    }

    /// Persiste un registro histórico recibido por *catch-up* (`PedirSync`), aceptando registros
    /// de épocas `<= epoca_maxima` y devolviendo los recién comprometidos.
    pub fn aplicar_catchup(
        &self,
        registro: RegistroWalEvento,
        commit_seq_lider: u64,
    ) -> Result<(bool, Vec<RegistroWalEvento>), ErrorPersistencia> {
        self.aplicar_replicado_con_modo(registro, commit_seq_lider, true)
    }

    /// Persiste un lote contiguo de registros recibidos por `SyncWalLote` en un único `sync_data`.
    pub fn aplicar_lote_replicado(
        &self,
        registros: Vec<RegistroWalEvento>,
        commit_seq_lider: u64,
    ) -> Result<(bool, Vec<RegistroWalEvento>), ErrorPersistencia> {
        let (tx_resp, rx_resp) = mpsc::channel();
        self.tx
            .send(SolicitudEscritura::AplicarLoteReplicado {
                registros,
                commit_seq_lider,
                respuesta: tx_resp,
            })
            .map_err(|_| {
                ErrorPersistencia::Recuperacion(String::from("Actor EscritorWal detenido"))
            })?;
        rx_resp.recv().map_err(|_| {
            ErrorPersistencia::Recuperacion(String::from("Actor EscritorWal cerrado"))
        })?
    }

    /// Envía al actor una solicitud `AplicarReplicado` indicando si es *push* o *catch-up*.
    fn aplicar_replicado_con_modo(
        &self,
        registro: RegistroWalEvento,
        commit_seq_lider: u64,
        es_catchup: bool,
    ) -> Result<(bool, Vec<RegistroWalEvento>), ErrorPersistencia> {
        let (tx_resp, rx_resp) = mpsc::channel();
        self.tx
            .send(SolicitudEscritura::AplicarReplicado {
                registro,
                commit_seq_lider,
                es_catchup,
                respuesta: tx_resp,
            })
            .map_err(|_| {
                ErrorPersistencia::Recuperacion(String::from("Actor EscritorWal detenido"))
            })?;
        rx_resp.recv().map_err(|_| {
            ErrorPersistencia::Recuperacion(String::from("Actor EscritorWal cerrado"))
        })?
    }

    /// Avanza `commit_seq` para `evento_id` (respetando fencing si `epoca > 0`) y devuelve los
    /// registros recién comprometidos listos para aplicar en RAM.
    pub fn avanzar_commit(
        &self,
        evento_id: u32,
        epoca: u64,
        commit_seq: u64,
    ) -> Result<Vec<RegistroWalEvento>, ErrorPersistencia> {
        let (tx_resp, rx_resp) = mpsc::channel();
        self.tx
            .send(SolicitudEscritura::AvanzarCommit {
                evento_id,
                epoca,
                commit_seq,
                respuesta: tx_resp,
            })
            .map_err(|_| {
                ErrorPersistencia::Recuperacion(String::from("Actor EscritorWal detenido"))
            })?;
        rx_resp.recv().map_err(|_| {
            ErrorPersistencia::Recuperacion(String::from("Actor EscritorWal cerrado"))
        })?
    }

    /// Compromete todos los registros locales de `evento_id` hasta su `ultimo_seq`.
    pub fn comprometer_local(
        &self,
        evento_id: u32,
    ) -> Result<Vec<RegistroWalEvento>, ErrorPersistencia> {
        let (tx_resp, rx_resp) = mpsc::channel();
        self.tx
            .send(SolicitudEscritura::ComprometerLocal {
                evento_id,
                respuesta: tx_resp,
            })
            .map_err(|_| {
                ErrorPersistencia::Recuperacion(String::from("Actor EscritorWal detenido"))
            })?;
        rx_resp.recv().map_err(|_| {
            ErrorPersistencia::Recuperacion(String::from("Actor EscritorWal cerrado"))
        })?
    }

    /// Trunca el archivo WAL de `evento_id` hasta `hasta_seq` al resolver una divergencia.
    pub fn truncar_hasta(&self, evento_id: u32, hasta_seq: u64) -> Result<(), ErrorPersistencia> {
        let (tx_resp, rx_resp) = mpsc::channel();
        self.tx
            .send(SolicitudEscritura::TruncarHasta {
                evento_id,
                hasta_seq,
                respuesta: tx_resp,
            })
            .map_err(|_| {
                ErrorPersistencia::Recuperacion(String::from("Actor EscritorWal detenido"))
            })?;
        rx_resp.recv().map_err(|_| {
            ErrorPersistencia::Recuperacion(String::from("Actor EscritorWal cerrado"))
        })?
    }

    /// Actualiza la época activa del actor para escrituras locales y fencing.
    pub fn actualizar_epoca(&self, epoca: u64) {
        let _ = self.tx.send(SolicitudEscritura::ActualizarEpoca { epoca });
    }
}

/// Entrada pendiente dentro de un lote de *group commit*.
type ItemLote = (
    u64,
    String,
    TipoOperacionWal,
    Sender<Result<(RegistroWalEvento, u64, u64), ErrorPersistencia>>,
);

/// Bucle principal del actor escritor: procesa solicitudes en orden FIFO estricto y agrupa
/// únicamente rachas contiguas de escrituras locales en un único `sync_data` por evento.
fn ejecutar_actor(
    directorio: PathBuf,
    sincronizar_disco: bool,
    demora_fsync: Duration,
    rx: Receiver<SolicitudEscritura>,
) {
    let mut wals: HashMap<u32, WalEvento> = HashMap::new();
    let mut turnos_por_evento: HashMap<u32, u64> = HashMap::new();
    let mut epoca_actual: u64 = 0;

    while let Ok(primera) = rx.recv() {
        let mut lote = vec![primera];
        while lote.len() < MAX_LOTE_GROUP_COMMIT {
            match rx.try_recv() {
                Ok(siguiente) => lote.push(siguiente),
                Err(_) => break,
            }
        }

        let mut escrituras_pendientes: BTreeMap<u32, Vec<ItemLote>> = BTreeMap::new();

        for solicitud in lote {
            match solicitud {
                SolicitudEscritura::EscribirLocal {
                    evento_id,
                    timestamp,
                    transaccion_id,
                    tipo,
                    respuesta,
                } => {
                    escrituras_pendientes.entry(evento_id).or_default().push((
                        timestamp,
                        transaccion_id,
                        tipo,
                        respuesta,
                    ));
                }
                otra => {
                    // Barrera FIFO: volcar la racha contigua de escrituras locales antes de
                    // ejecutar operaciones de replicación, commit, truncado o cambio de época.
                    if !escrituras_pendientes.is_empty() {
                        volcar_escrituras_locales(
                            &mut wals,
                            &mut turnos_por_evento,
                            &directorio,
                            sincronizar_disco,
                            demora_fsync,
                            epoca_actual,
                            std::mem::take(&mut escrituras_pendientes),
                        );
                    }
                    procesar_solicitud_unica(
                        &mut wals,
                        &mut epoca_actual,
                        &directorio,
                        sincronizar_disco,
                        demora_fsync,
                        otra,
                    );
                }
            }
        }

        if !escrituras_pendientes.is_empty() {
            volcar_escrituras_locales(
                &mut wals,
                &mut turnos_por_evento,
                &directorio,
                sincronizar_disco,
                demora_fsync,
                epoca_actual,
                escrituras_pendientes,
            );
        }
    }
}

/// Persiste una racha contigua de escrituras locales agrupadas por `evento_id` (*group commit*),
/// asignando un `turno` local monotónico por evento para preservar el orden de replicación.
fn volcar_escrituras_locales(
    wals: &mut HashMap<u32, WalEvento>,
    turnos_por_evento: &mut HashMap<u32, u64>,
    directorio: &PathBuf,
    sincronizar_disco: bool,
    demora_fsync: Duration,
    epoca_actual: u64,
    escrituras_por_evento: BTreeMap<u32, Vec<ItemLote>>,
) {
    for (evento_id, items) in escrituras_por_evento {
        let wal =
            match obtener_o_abrir(wals, directorio, evento_id, sincronizar_disco, demora_fsync) {
                Ok(w) => w,
                Err(err) => {
                    let msg = err.to_string();
                    for (_, _, _, resp) in items {
                        let _ = resp.send(Err(ErrorPersistencia::Recuperacion(msg.clone())));
                    }
                    continue;
                }
            };
        let epoca_escritura = epoca_actual.max(wal.epoca_maxima());
        let commit_previo = wal.commit_seq();
        let (payloads, respuestas): (Vec<_>, Vec<_>) = items
            .into_iter()
            .map(|(ts, tx, tipo, resp)| ((ts, tx, tipo), resp))
            .unzip();

        match wal.registrar_lote(epoca_escritura, &payloads) {
            Ok(registros) => {
                let contador_turno = turnos_por_evento.entry(evento_id).or_insert(0);
                for (reg, resp) in registros.into_iter().zip(respuestas.into_iter()) {
                    let turno = *contador_turno;
                    *contador_turno = contador_turno.saturating_add(1);
                    let _ = resp.send(Ok((reg, commit_previo, turno)));
                }
            }
            Err(err) => {
                let msg = err.to_string();
                for resp in respuestas {
                    let _ = resp.send(Err(ErrorPersistencia::Recuperacion(msg.clone())));
                }
            }
        }
    }
}

/// Ejecuta una solicitud individual (no `EscribirLocal`) respetando el orden FIFO del canal.
fn procesar_solicitud_unica(
    wals: &mut HashMap<u32, WalEvento>,
    epoca_actual: &mut u64,
    directorio: &PathBuf,
    sincronizar_disco: bool,
    demora_fsync: Duration,
    solicitud: SolicitudEscritura,
) {
    match solicitud {
        SolicitudEscritura::ActualizarEpoca { epoca } => {
            if epoca > *epoca_actual {
                *epoca_actual = epoca;
                for wal in wals.values_mut() {
                    let _ = wal.registrar_epoca(epoca);
                }
            }
        }
        SolicitudEscritura::AplicarReplicado {
            registro,
            commit_seq_lider,
            es_catchup,
            respuesta,
        } => {
            let res = obtener_o_abrir(
                wals,
                directorio,
                registro.evento_id,
                sincronizar_disco,
                demora_fsync,
            )
            .and_then(|wal| {
                let antes = wal.ultimo_seq();
                let comprometidos = if es_catchup {
                    wal.aplicar_catchup_con_epoca(&registro, commit_seq_lider)?
                } else {
                    wal.aplicar_replicado_con_epoca(&registro, commit_seq_lider)?
                };
                Ok((wal.ultimo_seq() > antes, comprometidos))
            });
            let _ = respuesta.send(res);
        }
        SolicitudEscritura::AplicarLoteReplicado {
            registros,
            commit_seq_lider,
            respuesta,
        } => {
            let res = match registros.first() {
                None => Ok((false, Vec::new())),
                Some(primero) => obtener_o_abrir(
                    wals,
                    directorio,
                    primero.evento_id,
                    sincronizar_disco,
                    demora_fsync,
                )
                .and_then(|wal| wal.aplicar_lote_replicado(&registros, commit_seq_lider)),
            };
            let _ = respuesta.send(res);
        }
        SolicitudEscritura::AvanzarCommit {
            evento_id,
            epoca,
            commit_seq,
            respuesta,
        } => {
            let res = obtener_o_abrir(wals, directorio, evento_id, sincronizar_disco, demora_fsync)
                .and_then(|wal| {
                    if epoca > 0 && epoca < wal.epoca_maxima() {
                        return Err(ErrorPersistencia::EpocaObsoleta {
                            actual: wal.epoca_maxima(),
                            recibida: epoca,
                        });
                    }
                    if epoca > wal.epoca_maxima() {
                        wal.registrar_epoca(epoca)?;
                    }
                    wal.avanzar_commit(commit_seq)
                });
            let _ = respuesta.send(res);
        }
        SolicitudEscritura::ComprometerLocal {
            evento_id,
            respuesta,
        } => {
            let res = obtener_o_abrir(wals, directorio, evento_id, sincronizar_disco, demora_fsync)
                .and_then(|wal| {
                    let objetivo = wal.ultimo_seq();
                    wal.avanzar_commit(objetivo)
                });
            let _ = respuesta.send(res);
        }
        SolicitudEscritura::TruncarHasta {
            evento_id,
            hasta_seq,
            respuesta,
        } => {
            let res = obtener_o_abrir(wals, directorio, evento_id, sincronizar_disco, demora_fsync)
                .and_then(|wal| wal.truncar_a_seq(hasta_seq));
            let _ = respuesta.send(res);
        }
        SolicitudEscritura::EscribirLocal { .. } => {}
    }
}

/// Abre o recupera del mapa interno el [`WalEvento`] de `evento_id`.
fn obtener_o_abrir<'a>(
    wals: &'a mut HashMap<u32, WalEvento>,
    directorio: &PathBuf,
    evento_id: u32,
    sincronizar_disco: bool,
    demora_fsync: Duration,
) -> Result<&'a mut WalEvento, ErrorPersistencia> {
    if let std::collections::hash_map::Entry::Vacant(entrada) = wals.entry(evento_id) {
        let wal =
            WalEvento::abrir_completo(directorio, evento_id, sincronizar_disco, demora_fsync)?;
        entrada.insert(wal);
    }
    wals.get_mut(&evento_id)
        .ok_or_else(|| ErrorPersistencia::Recuperacion(format!("WAL #{evento_id} no disponible")))
}
