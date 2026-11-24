//! Escritor append-only thread-safe de logs estructurados para los procesos batch.

use crate::constantes::{PREFIJO_LOG_PAGOS, PREFIJO_LOG_VENTAS};
use crate::persistencia::error_persistencia::ErrorPersistencia;
use crate::persistencia::registro_pago_batch::RegistroPagoBatch;
use crate::persistencia::registro_venta_diaria::RegistroVentaDiaria;
use std::fs::{self, File, OpenOptions};
use std::io::{BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
use std::sync::Mutex;

/// Genera los logs `data/ventas_YYYY_MM_DD.jsonl` y `data/pagos_YYYY_MM.jsonl` en formato NDJSON.
///
/// Usa un `Mutex` independiente para ventas y otro para pagos (nunca adquiridos en simultáneo),
/// manteniendo el descriptor `File` abierto mientras no cambie la fecha/mes y saneando cualquier
/// cola truncada (línea final sin `\n` tras un `kill -9`) antes de escribir en modo append.
pub struct LoggerBatch {
    directorio: PathBuf,
    ventas_abierto: Mutex<Option<(PathBuf, File)>>,
    pagos_abierto: Mutex<Option<(PathBuf, File)>>,
}

impl LoggerBatch {
    /// Crea un escritor de logs batch apuntando a `directorio` (lo crea si no existe).
    pub fn nuevo(directorio: impl Into<PathBuf>) -> Result<Self, ErrorPersistencia> {
        let directorio = directorio.into();
        fs::create_dir_all(&directorio)?;
        Ok(Self {
            directorio,
            ventas_abierto: Mutex::new(None),
            pagos_abierto: Mutex::new(None),
        })
    }

    /// Directorio donde se escriben los archivos de logs batch.
    pub fn directorio(&self) -> &Path {
        &self.directorio
    }

    /// Calcula la ruta estándar `{directorio}/ventas_YYYY_MM_DD.jsonl` a partir de `YYYY-MM-DD`.
    pub fn ruta_ventas_dia(&self, fecha_iso: &str) -> PathBuf {
        let normalizada = fecha_iso.replace('-', "_");
        self.directorio
            .join(format!("{PREFIJO_LOG_VENTAS}{normalizada}.jsonl"))
    }

    /// Calcula la ruta estándar `{directorio}/pagos_YYYY_MM.jsonl` a partir de `YYYY-MM`.
    pub fn ruta_pagos_mes(&self, periodo_iso: &str) -> PathBuf {
        let normalizado = periodo_iso.replace('-', "_");
        self.directorio
            .join(format!("{PREFIJO_LOG_PAGOS}{normalizado}.jsonl"))
    }

    /// Persiste una venta confirmada en el archivo `ventas_YYYY_MM_DD.jsonl` correspondiente.
    pub fn registrar_venta(
        &self,
        registro: &RegistroVentaDiaria,
    ) -> Result<PathBuf, ErrorPersistencia> {
        let ruta = self.ruta_ventas_dia(&registro.fecha);
        let mut linea = serde_json::to_string(registro)?;
        linea.push('\n');

        let mut guard = self.ventas_abierto.lock()?;
        Self::append_con_cache(&mut guard, &ruta, linea.as_bytes())?;
        Ok(ruta)
    }

    /// Persiste un pago en `pagos_YYYY_MM.jsonl` para el período indicado (`YYYY-MM` o `YYYY_MM`).
    pub fn registrar_pago(
        &self,
        periodo: &str,
        registro: &RegistroPagoBatch,
    ) -> Result<PathBuf, ErrorPersistencia> {
        let ruta = self.ruta_pagos_mes(periodo);
        let mut linea = serde_json::to_string(registro)?;
        linea.push('\n');

        let mut guard = self.pagos_abierto.lock()?;
        Self::append_con_cache(&mut guard, &ruta, linea.as_bytes())?;
        Ok(ruta)
    }

    /// Reutiliza el `File` cacheado si coincide con `ruta`; de lo contrario sanea colas truncadas
    /// en `ruta`, abre el archivo y persiste `datos` con `sync_data`.
    fn append_con_cache(
        cache: &mut Option<(PathBuf, File)>,
        ruta: &Path,
        datos: &[u8],
    ) -> Result<(), ErrorPersistencia> {
        let necesita_abrir = cache.as_ref().is_none_or(|(actual, _)| actual != ruta);
        if necesita_abrir {
            Self::sanear_cola_truncada(ruta)?;
            let archivo = OpenOptions::new().create(true).append(true).open(ruta)?;
            *cache = Some((ruta.to_path_buf(), archivo));
        }
        if let Some((_, archivo)) = cache.as_mut() {
            if let Err(error) = archivo
                .write_all(datos)
                .and_then(|()| archivo.flush())
                .and_then(|()| archivo.sync_data())
            {
                *cache = None;
                return Err(error.into());
            }
        }
        Ok(())
    }

    /// Si el archivo existe y termina con una línea sin `\n` (por ejemplo tras `kill -9`),
    /// trunca esa cola incompleta hasta el último `\n` válido para no corromper futuras escrituras.
    fn sanear_cola_truncada(ruta: &Path) -> Result<(), ErrorPersistencia> {
        if !ruta.exists() {
            return Ok(());
        }
        let archivo = File::open(ruta)?;
        let mut lector = BufReader::new(archivo);
        let mut linea = Vec::new();
        let mut offset_valido = 0u64;
        let mut tuvo_cola = false;

        loop {
            linea.clear();
            let n = lector.read_until(b'\n', &mut linea)?;
            if n == 0 {
                break;
            }
            if linea.ends_with(b"\n") {
                offset_valido = offset_valido.saturating_add(n as u64);
            } else {
                tuvo_cola = true;
                break;
            }
        }

        if tuvo_cola {
            let trunc = OpenOptions::new().write(true).open(ruta)?;
            trunc.set_len(offset_valido)?;
            trunc.sync_data()?;
        }
        Ok(())
    }
}
