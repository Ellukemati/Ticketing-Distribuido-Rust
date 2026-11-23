//! Escritor append-only thread-safe de logs estructurados para los procesos batch.

use crate::constantes::{PREFIJO_LOG_PAGOS, PREFIJO_LOG_VENTAS};
use crate::persistencia::error_persistencia::ErrorPersistencia;
use crate::persistencia::registro_pago_batch::RegistroPagoBatch;
use crate::persistencia::registro_venta_diaria::RegistroVentaDiaria;
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::Mutex;

/// Genera los logs `data/ventas_YYYY_MM_DD.jsonl` y `data/pagos_YYYY_MM.jsonl` en formato NDJSON.
///
/// Usa un `Mutex` independiente para ventas y otro para pagos (nunca adquiridos en simultáneo),
/// garantizando escrituras atómicas por línea y ausencia total de deadlocks.
pub struct LoggerBatch {
    directorio: PathBuf,
    lock_ventas: Mutex<()>,
    lock_pagos: Mutex<()>,
}

impl LoggerBatch {
    /// Crea un escritor de logs batch apuntando a `directorio` (lo crea si no existe).
    pub fn nuevo(directorio: impl Into<PathBuf>) -> Result<Self, ErrorPersistencia> {
        let directorio = directorio.into();
        fs::create_dir_all(&directorio)?;
        Ok(Self {
            directorio,
            lock_ventas: Mutex::new(()),
            lock_pagos: Mutex::new(()),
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

        let _guard = self.lock_ventas.lock()?;
        Self::append_sincronizado(&ruta, linea.as_bytes())?;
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

        let _guard = self.lock_pagos.lock()?;
        Self::append_sincronizado(&ruta, linea.as_bytes())?;
        Ok(ruta)
    }

    /// Abre el archivo en modo append, escribe los bytes y sincroniza a disco.
    fn append_sincronizado(ruta: &Path, datos: &[u8]) -> Result<(), ErrorPersistencia> {
        let mut archivo = OpenOptions::new().create(true).append(true).open(ruta)?;
        archivo.write_all(datos)?;
        archivo.flush()?;
        archivo.sync_data()?;
        Ok(())
    }
}
