//! Gestor del Sharded WAL: lecturas *lock-free* en streaming y escrituras vía [`EscritorWal`].

use crate::constantes::{PREFIJO_WAL_EVENTO, PRESUPUESTO_BYTES_SYNC};
use crate::persistencia::error_persistencia::ErrorPersistencia;
use crate::persistencia::escritor_wal::EscritorWal;
use crate::persistencia::estado_compra_wal::EstadoCompraWal;
use crate::persistencia::registro_wal_evento::RegistroWalEvento;
use crate::persistencia::tipo_operacion_wal::TipoOperacionWal;
use crate::persistencia::wal_evento::WalEvento;
use std::collections::HashMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::time::Duration;

/// Gestor concurrente del Sharded WAL sin `Mutex<WalEvento>`.
///
/// # Separación lecturas / escrituras
/// - **Lecturas (`leer_evento`, `leer_desde_seq`, `ultimo_seq`, `registros_faltantes`,
///   `consultar_estado_compra`):** acceden al archivo NDJSON en streaming de solo lectura sin
///   tomar ningún lock; nunca esperan al `fsync` del escritor.
/// - **Escrituras:** se canalizan a través del actor único [`EscritorWal`] con *group commit*.
pub struct GestorWal {
    directorio: PathBuf,
    escritor: EscritorWal,
}

impl GestorWal {
    /// Crea un gestor de Sharded WAL en `directorio`, creándolo si todavía no existe.
    pub fn nuevo(directorio: impl Into<PathBuf>) -> Result<Self, ErrorPersistencia> {
        Self::nuevo_con_sincronizacion(directorio, true)
    }

    /// Crea un gestor aislado para un nodo específico en `{dir_base}/nodo_{id_nodo}/`.
    pub fn para_nodo(dir_base: impl AsRef<Path>, id_nodo: u32) -> Result<Self, ErrorPersistencia> {
        let dir_nodo = dir_base.as_ref().join(format!("nodo_{id_nodo}"));
        Self::nuevo(dir_nodo)
    }

    /// Crea un gestor permitiendo controlar si cada append ejecuta `sync_data` en disco.
    pub fn nuevo_con_sincronizacion(
        directorio: impl Into<PathBuf>,
        sincronizar_disco: bool,
    ) -> Result<Self, ErrorPersistencia> {
        Self::nuevo_con_demora(directorio, sincronizar_disco, Duration::ZERO)
    }

    /// Crea un gestor con una demora artificial de `fsync` (para tests de disco lento).
    pub fn nuevo_con_demora(
        directorio: impl Into<PathBuf>,
        sincronizar_disco: bool,
        demora_fsync: Duration,
    ) -> Result<Self, ErrorPersistencia> {
        let directorio = directorio.into();
        fs::create_dir_all(&directorio)?;
        let escritor =
            EscritorWal::iniciar_con_demora(directorio.clone(), sincronizar_disco, demora_fsync);
        Ok(Self {
            directorio,
            escritor,
        })
    }

    /// Directorio raíz donde se almacenan los archivos `wal_evento_{id}.jsonl`.
    pub fn directorio(&self) -> &Path {
        &self.directorio
    }

    /// Referencia al actor [`EscritorWal`] que serializa escrituras con *group commit*.
    pub fn escritor(&self) -> &EscritorWal {
        &self.escritor
    }

    /// Ruta del archivo WAL correspondiente a `evento_id`.
    pub fn ruta_wal_evento(&self, evento_id: u32) -> PathBuf {
        WalEvento::ruta_para_evento(&self.directorio, evento_id)
    }

    /// Persiste una nueva mutación a través del actor escritor y devuelve el registro con su `seq`.
    pub fn registrar(
        &self,
        evento_id: u32,
        timestamp: u64,
        transaccion_id: impl Into<String>,
        tipo: TipoOperacionWal,
    ) -> Result<RegistroWalEvento, ErrorPersistencia> {
        let (reg, _, _) =
            self.escritor
                .escribir_local(evento_id, timestamp, transaccion_id.into(), tipo)?;
        let _ = self.escritor.avanzar_commit(evento_id, reg.epoca, reg.seq);
        Ok(reg)
    }

    /// Persiste en disco un registro replicado desde el líder (idempotente por `(seq, epoca)`).
    ///
    /// Devuelve `Ok(true)` si era nuevo o avanzó el log, o `Ok(false)` si ya existía con igual época.
    pub fn aplicar_replicado(
        &self,
        registro: &RegistroWalEvento,
    ) -> Result<bool, ErrorPersistencia> {
        let antes = self.ultimo_seq(registro.evento_id)?;
        let _ = self
            .escritor
            .aplicar_replicado(registro.clone(), registro.seq)?;
        let despues = self.ultimo_seq(registro.evento_id)?;
        Ok(despues > antes)
    }

    /// Actualiza la época activa para futuras escrituras locales y fencing.
    pub fn actualizar_epoca(&self, epoca: u64) {
        self.escritor.actualizar_epoca(epoca);
    }

    /// Trunca el archivo WAL de `evento_id` conservando solo `seq <= hasta_seq`.
    pub fn truncar_a_seq(&self, evento_id: u32, hasta_seq: u64) -> Result<(), ErrorPersistencia> {
        self.escritor.truncar_hasta(evento_id, hasta_seq)
    }

    /// Devuelve el último número de secuencia persistido para `evento_id` (`0` si no hay registros).
    ///
    /// Lectura pura en streaming: nunca espera al `fsync` del escritor.
    pub fn ultimo_seq(&self, evento_id: u32) -> Result<u64, ErrorPersistencia> {
        let ruta = self.ruta_wal_evento(evento_id);
        Ok(WalEvento::leer_seq_y_epoca_en_ruta(ruta)?.0)
    }

    /// Devuelve `(ultimo_seq, ultima_epoca)` persistidos para `evento_id` sin tomar locks.
    pub fn ultimo_seq_y_epoca(&self, evento_id: u32) -> Result<(u64, u64), ErrorPersistencia> {
        let ruta = self.ruta_wal_evento(evento_id);
        WalEvento::leer_seq_y_epoca_en_ruta(ruta)
    }

    /// Lee todos los registros válidos del WAL de `evento_id` desde disco sin locks.
    pub fn leer_evento(&self, evento_id: u32) -> Result<Vec<RegistroWalEvento>, ErrorPersistencia> {
        let ruta = self.ruta_wal_evento(evento_id);
        WalEvento::leer_registros_desde_ruta(ruta)
    }

    /// Devuelve todos los registros del WAL de `evento_id` con `seq > desde_seq` en streaming sin locks.
    pub fn leer_desde_seq(
        &self,
        evento_id: u32,
        desde_seq: u64,
    ) -> Result<Vec<RegistroWalEvento>, ErrorPersistencia> {
        let ruta = self.ruta_wal_evento(evento_id);
        WalEvento::leer_desde_seq_en_ruta(ruta, desde_seq)
    }

    /// Consulta el estado histórico de `transaccion_id` en el WAL de `evento_id` (sin locks).
    ///
    /// Permite a [`ResolutorHuerfanas`](crate::persistencia::ResolutorHuerfanas) y reintentos
    /// distinguir una compra ya confirmada de una inexistente o cancelada sin guardar el historial
    /// en `Evento`.
    pub fn consultar_estado_compra(
        &self,
        evento_id: u32,
        transaccion_id: &str,
    ) -> Result<EstadoCompraWal, ErrorPersistencia> {
        let ruta = self.ruta_wal_evento(evento_id);
        if !ruta.exists() {
            return Ok(EstadoCompraWal::Inexistente);
        }
        let mut estado = EstadoCompraWal::Inexistente;
        WalEvento::recorrer_streaming(&ruta, |reg| {
            if reg.transaccion_id != transaccion_id {
                return;
            }
            match reg.tipo {
                TipoOperacionWal::ReservaTemporal {
                    cliente_id,
                    monto,
                    asientos,
                    expira_ts,
                } => {
                    estado = EstadoCompraWal::Reservada {
                        asientos,
                        expira_ts,
                        cliente_id,
                        monto,
                    };
                }
                TipoOperacionWal::VentaConfirmada {
                    asientos,
                    ticket_ids,
                } => {
                    estado = EstadoCompraWal::Confirmada {
                        asientos,
                        ticket_ids,
                    };
                }
                TipoOperacionWal::ReservaCancelada { .. } => {
                    estado = EstadoCompraWal::Cancelada;
                }
                TipoOperacionWal::MolineteIngreso { .. } => {}
            }
        })?;
        Ok(estado)
    }

    /// Devuelve el mapa `{ evento_id -> ultimo_seq }` de todos los eventos presentes en disco.
    pub fn progreso_local(&self) -> Result<HashMap<u32, u64>, ErrorPersistencia> {
        let eventos = self.listar_eventos_en_disco()?;
        let mut progreso = HashMap::with_capacity(eventos.len());
        for evento_id in eventos {
            let seq = self.ultimo_seq(evento_id)?;
            progreso.insert(evento_id, seq);
        }
        Ok(progreso)
    }

    /// Devuelve el mapa `{ evento_id -> (ultimo_seq, ultima_epoca) }` para detectar divergencias.
    pub fn progreso_local_con_epoca(&self) -> Result<HashMap<u32, (u64, u64)>, ErrorPersistencia> {
        let eventos = self.listar_eventos_en_disco()?;
        let mut progreso = HashMap::with_capacity(eventos.len());
        for evento_id in eventos {
            let par = self.ultimo_seq_y_epoca(evento_id)?;
            progreso.insert(evento_id, par);
        }
        Ok(progreso)
    }

    /// Verifica si el par `(seq_remoto, epoca_remota)` de un follower diverge del log local.
    ///
    /// Solo reporta divergencia cuando el nodo local tiene autoridad (época mayor) sobre el
    /// sufijo del solicitante:
    /// - Si el registro local en `seq_remoto` tiene una época estrictamente mayor a `epoca_remota`.
    /// - Si `seq_remoto` excede nuestro `ultimo_seq` y nuestra `epoca_maxima` es estrictamente
    ///   mayor a `epoca_remota` (caso de líder depuesto con sufijo no comprometido).
    pub fn detectar_divergencia(
        &self,
        evento_id: u32,
        seq_remoto: u64,
        epoca_remota: u64,
    ) -> Result<Option<u64>, ErrorPersistencia> {
        if seq_remoto == 0 {
            return Ok(None);
        }
        let epoca_meta = WalEvento::leer_epoca_maxima_en_dir(&self.directorio, evento_id);
        let ruta = self.ruta_wal_evento(evento_id);
        if !ruta.exists() {
            return if epoca_meta > epoca_remota {
                Ok(Some(0))
            } else {
                Ok(None)
            };
        }
        let mut ultimo_comun = 0u64;
        let mut epoca_max_local = epoca_meta;
        let mut epoca_en_seq: Option<u64> = None;
        WalEvento::recorrer_streaming(&ruta, |reg| {
            if reg.epoca > epoca_max_local {
                epoca_max_local = reg.epoca;
            }
            if reg.seq == seq_remoto {
                epoca_en_seq = Some(reg.epoca);
            }
            if reg.seq < seq_remoto && reg.epoca <= epoca_remota {
                ultimo_comun = reg.seq;
            }
        })?;
        match epoca_en_seq {
            Some(ep_local) if ep_local > epoca_remota => Ok(Some(ultimo_comun)),
            Some(_) => Ok(None),
            None if epoca_max_local > epoca_remota => Ok(Some(ultimo_comun)),
            None => Ok(None),
        }
    }

    /// Suma de `ultimo_seq` de todos los eventos locales.
    pub fn total_seq(&self) -> u64 {
        self.progreso_local()
            .map(|mapa| mapa.values().copied().fold(0u64, u64::saturating_add))
            .unwrap_or(0)
    }

    /// Recolecta hasta `max_registros` registros faltantes respecto a `progreso_remoto`,
    /// respetando el presupuesto de bytes serializados (`48 KiB`).
    pub fn registros_faltantes(
        &self,
        progreso_remoto: &HashMap<u32, u64>,
        max_registros: usize,
    ) -> Result<Vec<RegistroWalEvento>, ErrorPersistencia> {
        self.registros_faltantes_filtrados(progreso_remoto, None, max_registros)
    }

    /// Recolecta registros faltantes opcionalmente restringidos a los eventos de `eventos_filtro`
    /// (usado por sharding en `PedirSync`).
    pub fn registros_faltantes_filtrados(
        &self,
        progreso_remoto: &HashMap<u32, u64>,
        eventos_filtro: Option<&[u32]>,
        max_registros: usize,
    ) -> Result<Vec<RegistroWalEvento>, ErrorPersistencia> {
        let eventos = self.listar_eventos_en_disco()?;
        let mut faltantes = Vec::new();
        let mut bytes_acumulados: usize = 0;

        for evento_id in eventos {
            if let Some(filtro) = eventos_filtro {
                if !filtro.contains(&evento_id) {
                    continue;
                }
            }
            if faltantes.len() >= max_registros {
                break;
            }
            let desde = progreso_remoto.get(&evento_id).copied().unwrap_or(0);
            let del_evento = self.leer_desde_seq(evento_id, desde)?;
            for registro in del_evento {
                if faltantes.len() >= max_registros {
                    break;
                }
                let tam = serde_json::to_string(&registro).map_or(256, |s| s.len() + 2);
                if !faltantes.is_empty() && bytes_acumulados + tam > PRESUPUESTO_BYTES_SYNC {
                    return Ok(faltantes);
                }
                bytes_acumulados += tam;
                faltantes.push(registro);
            }
        }
        Ok(faltantes)
    }

    /// Escanea el directorio y devuelve ordenados los IDs de eventos que poseen archivo WAL.
    pub fn listar_eventos_en_disco(&self) -> Result<Vec<u32>, ErrorPersistencia> {
        let mut eventos = Vec::new();
        for entrada in fs::read_dir(&self.directorio)? {
            let entrada = entrada?;
            let nombre = entrada.file_name();
            let Some(texto) = nombre.to_str() else {
                continue;
            };
            if let Some(id_texto) = texto
                .strip_prefix(PREFIJO_WAL_EVENTO)
                .and_then(|s| s.strip_suffix(".jsonl"))
            {
                if let Ok(evento_id) = id_texto.parse::<u32>() {
                    eventos.push(evento_id);
                }
            }
        }
        eventos.sort_unstable();
        Ok(eventos)
    }
}
