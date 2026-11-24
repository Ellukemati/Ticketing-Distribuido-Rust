//! Gestor concurrente de Sharded WAL (un archivo y lock independiente por evento).

use crate::constantes::{PREFIJO_WAL_EVENTO, PRESUPUESTO_BYTES_SYNC};
use crate::persistencia::error_persistencia::ErrorPersistencia;
use crate::persistencia::registro_wal_evento::RegistroWalEvento;
use crate::persistencia::tipo_operacion_wal::TipoOperacionWal;
use crate::persistencia::wal_evento::WalEvento;
use std::collections::HashMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, RwLock};

/// Gestor thread-safe de archivos WAL particionados por `evento_id`.
///
/// # Estrategia de Concurrencia (Sin Deadlocks)
/// - El mapa de eventos está protegido por un `RwLock` y guarda `Arc<Mutex<WalEvento>>`.
/// - Para escribir en el WAL de un evento, primero se obtiene y clona el `Arc` bajo el lock del
///   mapa y **se suelta el `RwLock` antes de tomar el `Mutex` del archivo**.
/// - Al nunca sostener dos locks a la vez ni bloquear eventos distintos entre sí, las escrituras
///   sobre diferentes eventos avanzan en paralelo y es imposible formar espera circular.
pub struct GestorWal {
    directorio: PathBuf,
    sincronizar_disco: bool,
    wals: RwLock<HashMap<u32, Arc<Mutex<WalEvento>>>>,
}

impl GestorWal {
    /// Crea un gestor de Sharded WAL en `directorio`, creándolo si todavía no existe.
    pub fn nuevo(directorio: impl Into<PathBuf>) -> Result<Self, ErrorPersistencia> {
        Self::nuevo_con_sincronizacion(directorio, true)
    }

    /// Crea un gestor aislado para un nodo específico en `{dir_base}/nodo_{id_nodo}/`.
    ///
    /// Evita colisiones de archivos WAL cuando múltiples instancias de `nodo_backend` corren
    /// en la misma máquina simulando discos independientes.
    pub fn para_nodo(dir_base: impl AsRef<Path>, id_nodo: u32) -> Result<Self, ErrorPersistencia> {
        let dir_nodo = dir_base.as_ref().join(format!("nodo_{id_nodo}"));
        Self::nuevo(dir_nodo)
    }

    /// Crea un gestor permitiendo controlar si cada append ejecuta `sync_data` en disco.
    pub fn nuevo_con_sincronizacion(
        directorio: impl Into<PathBuf>,
        sincronizar_disco: bool,
    ) -> Result<Self, ErrorPersistencia> {
        let directorio = directorio.into();
        fs::create_dir_all(&directorio)?;
        Ok(Self {
            directorio,
            sincronizar_disco,
            wals: RwLock::new(HashMap::new()),
        })
    }

    /// Directorio raíz donde se almacenan los archivos `wal_evento_{id}.jsonl`.
    pub fn directorio(&self) -> &Path {
        &self.directorio
    }

    /// Ruta del archivo WAL correspondiente a `evento_id`.
    pub fn ruta_wal_evento(&self, evento_id: u32) -> PathBuf {
        WalEvento::ruta_para_evento(&self.directorio, evento_id)
    }

    /// Persiste una nueva mutación en el WAL del evento y devuelve el registro con su `seq`.
    pub fn registrar(
        &self,
        evento_id: u32,
        timestamp: u64,
        transaccion_id: impl Into<String>,
        tipo: TipoOperacionWal,
    ) -> Result<RegistroWalEvento, ErrorPersistencia> {
        let wal = self.obtener_o_abrir_wal(evento_id)?;
        let mut guard = wal.lock()?;
        guard.registrar(timestamp, transaccion_id, tipo)
    }

    /// Persiste una nueva mutación y devuelve el registro junto con el offset previo en bytes,
    /// permitiendo revertirla con [`revertir_ultimo`](Self::revertir_ultimo) si falla el quórum.
    pub fn registrar_con_offset(
        &self,
        evento_id: u32,
        timestamp: u64,
        transaccion_id: impl Into<String>,
        tipo: TipoOperacionWal,
    ) -> Result<(RegistroWalEvento, u64), ErrorPersistencia> {
        let wal = self.obtener_o_abrir_wal(evento_id)?;
        let mut guard = wal.lock()?;
        guard.registrar_con_offset(timestamp, transaccion_id, tipo)
    }

    /// Revierte el último registro escrito en el WAL de `evento_id` truncando hasta
    /// `offset_previo` y restaurando `ultimo_seq` a `seq_previo`.
    pub fn revertir_ultimo(
        &self,
        evento_id: u32,
        offset_previo: u64,
        seq_previo: u64,
    ) -> Result<(), ErrorPersistencia> {
        let wal = self.obtener_o_abrir_wal(evento_id)?;
        let mut guard = wal.lock()?;
        guard.truncar_hasta(offset_previo, seq_previo)
    }

    /// Persiste en disco un registro replicado desde el Líder (operación idempotente por `seq`).
    ///
    /// Devuelve `Ok(true)` si el registro era nuevo y se persistió, o `Ok(false)` si ya existía.
    pub fn aplicar_replicado(
        &self,
        registro: &RegistroWalEvento,
    ) -> Result<bool, ErrorPersistencia> {
        let wal = self.obtener_o_abrir_wal(registro.evento_id)?;
        let mut guard = wal.lock()?;
        guard.aplicar_replicado(registro)
    }

    /// Igual que [`aplicar_replicado`](Self::aplicar_replicado), devolviendo `Ok(Some(offset_previo))`
    /// cuando el registro era nuevo para permitir revertirlo si falla la mutación en RAM.
    pub fn aplicar_replicado_con_offset(
        &self,
        registro: &RegistroWalEvento,
    ) -> Result<Option<u64>, ErrorPersistencia> {
        let wal = self.obtener_o_abrir_wal(registro.evento_id)?;
        let mut guard = wal.lock()?;
        guard.aplicar_replicado_con_offset(registro)
    }

    /// Devuelve el último número de secuencia persistido para `evento_id` (`0` si no hay registros).
    pub fn ultimo_seq(&self, evento_id: u32) -> Result<u64, ErrorPersistencia> {
        let wal = self.obtener_o_abrir_wal(evento_id)?;
        let guard = wal.lock()?;
        Ok(guard.ultimo_seq())
    }

    /// Lee todos los registros válidos del WAL de `evento_id` desde disco bajo su `Mutex`.
    pub fn leer_evento(&self, evento_id: u32) -> Result<Vec<RegistroWalEvento>, ErrorPersistencia> {
        let ruta = self.ruta_wal_evento(evento_id);
        if !ruta.exists() {
            return Ok(Vec::new());
        }
        let wal = self.obtener_o_abrir_wal(evento_id)?;
        let guard = wal.lock()?;
        guard.leer_todos()
    }

    /// Devuelve todos los registros del WAL de `evento_id` con `seq > desde_seq` en streaming.
    pub fn leer_desde_seq(
        &self,
        evento_id: u32,
        desde_seq: u64,
    ) -> Result<Vec<RegistroWalEvento>, ErrorPersistencia> {
        let ruta = self.ruta_wal_evento(evento_id);
        if !ruta.exists() {
            return Ok(Vec::new());
        }
        let wal = self.obtener_o_abrir_wal(evento_id)?;
        let guard = wal.lock()?;
        guard.leer_desde_seq(desde_seq)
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

    /// Suma de `ultimo_seq` de todos los eventos locales, usada para comparar frescura en elecciones.
    pub fn total_seq(&self) -> u64 {
        self.progreso_local()
            .map(|mapa| mapa.values().copied().fold(0u64, u64::saturating_add))
            .unwrap_or(0)
    }

    /// Recolecta hasta `max_registros` registros faltantes respecto a `progreso_remoto`,
    /// respetando además un presupuesto de bytes serializados (`48 KiB`) para no exceder el
    /// límite de línea de control (`64 KiB`).
    pub fn registros_faltantes(
        &self,
        progreso_remoto: &HashMap<u32, u64>,
        max_registros: usize,
    ) -> Result<Vec<RegistroWalEvento>, ErrorPersistencia> {
        let eventos = self.listar_eventos_en_disco()?;
        let mut faltantes = Vec::new();
        let mut bytes_acumulados: usize = 0;

        for evento_id in eventos {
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

    /// Obtiene el `Arc<Mutex<WalEvento>>` del mapa o abre el archivo si es la primera vez.
    fn obtener_o_abrir_wal(
        &self,
        evento_id: u32,
    ) -> Result<Arc<Mutex<WalEvento>>, ErrorPersistencia> {
        {
            let lectura = self.wals.read()?;
            if let Some(wal) = lectura.get(&evento_id) {
                return Ok(Arc::clone(wal));
            }
        }

        let mut escritura = self.wals.write()?;
        if let Some(wal) = escritura.get(&evento_id) {
            return Ok(Arc::clone(wal));
        }

        let wal =
            WalEvento::abrir_con_opciones(&self.directorio, evento_id, self.sincronizar_disco)?;
        let compartido = Arc::new(Mutex::new(wal));
        escritura.insert(evento_id, Arc::clone(&compartido));
        Ok(compartido)
    }
}
