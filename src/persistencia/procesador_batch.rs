//! Procesador batch concurrente (MapReduce con `std::thread::scope`) para reportes impositivos.

use crate::constantes::{PREFIJO_LOG_PAGOS, PREFIJO_LOG_VENTAS};
use crate::persistencia::error_persistencia::ErrorPersistencia;
use crate::persistencia::registro_pago_batch::RegistroPagoBatch;
use crate::persistencia::registro_venta_diaria::RegistroVentaDiaria;
use crate::persistencia::reporte_diario::ReporteDiario;
use crate::persistencia::reporte_mensual::ReporteMensual;
use crate::persistencia::resumen_evento_diario::ResumenEventoDiario;
use crate::protocolo::EstadoPago;
use std::fs::{self, File};
use std::io::{BufRead, BufReader};
use std::path::{Path, PathBuf};
use std::thread;

/// Procesa archivos de logs NDJSON en paralelo (fase Map) y consolida resultados (fase Reduce).
///
/// # Modelo de Concurrencia y Memoria
/// - Acota los hilos de trabajo a `std::thread::available_parallelism()` repartiendo los archivos
///   en bloques (*chunks*) dentro de `std::thread::scope`, evitando crear cientos de hilos si
///   hay muchos archivos de entrada.
/// - Cada archivo se lee en streaming reutilizando un único buffer de bytes (`read_until`),
///   tolerando una última línea truncada por `kill -9`, sin estado compartido mutable ni locks.
pub struct ProcesadorBatch;

impl ProcesadorBatch {
    /// Busca archivos `ventas_*.jsonl` dentro de `directorio`, filtrando por `fecha` si se indica.
    pub fn buscar_archivos_ventas(
        directorio: impl AsRef<Path>,
        fecha: Option<&str>,
    ) -> Result<Vec<PathBuf>, ErrorPersistencia> {
        let patron = fecha.map(|f| format!("{PREFIJO_LOG_VENTAS}{}.jsonl", f.replace('-', "_")));
        Self::buscar_archivos_por_prefijo(directorio, PREFIJO_LOG_VENTAS, patron.as_deref())
    }

    /// Busca archivos `pagos_*.jsonl` dentro de `directorio`, filtrando por `periodo` si se indica.
    pub fn buscar_archivos_pagos(
        directorio: impl AsRef<Path>,
        periodo: Option<&str>,
    ) -> Result<Vec<PathBuf>, ErrorPersistencia> {
        let patron = periodo.map(|p| format!("{PREFIJO_LOG_PAGOS}{}.jsonl", p.replace('-', "_")));
        Self::buscar_archivos_por_prefijo(directorio, PREFIJO_LOG_PAGOS, patron.as_deref())
    }

    /// Genera el [`ReporteDiario`] consolidado a partir de uno o más archivos de ventas NDJSON.
    pub fn generar_reporte_diario(
        archivos: &[PathBuf],
        fecha: impl Into<String>,
    ) -> Result<ReporteDiario, ErrorPersistencia> {
        let fecha = fecha.into();
        if archivos.is_empty() {
            return Ok(ReporteDiario::vacio(fecha));
        }
        if archivos.len() == 1 {
            return Self::map_archivo_ventas(&archivos[0], &fecha);
        }

        let tam_bloque = Self::tamano_bloque(archivos.len());
        let parciales: Vec<Result<ReporteDiario, ErrorPersistencia>> = thread::scope(|scope| {
            let mut handles = Vec::new();
            for bloque in archivos.chunks(tam_bloque) {
                let fecha_ref = fecha.as_str();
                handles.push(scope.spawn(move || {
                    let mut parcial = ReporteDiario::vacio(fecha_ref);
                    for ruta in bloque {
                        parcial.combinar(Self::map_archivo_ventas(ruta, fecha_ref)?);
                    }
                    Ok(parcial)
                }));
            }
            handles
                .into_iter()
                .map(|handle| {
                    handle
                        .join()
                        .unwrap_or(Err(ErrorPersistencia::LockEnvenenado))
                })
                .collect()
        });

        let mut total = ReporteDiario::vacio(fecha);
        for parcial in parciales {
            total.combinar(parcial?);
        }
        Ok(total)
    }

    /// Genera el [`ReporteMensual`] consolidado a partir de uno o más archivos de pagos NDJSON.
    pub fn generar_reporte_mensual(
        archivos: &[PathBuf],
        periodo: impl Into<String>,
    ) -> Result<ReporteMensual, ErrorPersistencia> {
        let periodo = periodo.into();
        if archivos.is_empty() {
            return Ok(ReporteMensual::vacio(periodo));
        }
        if archivos.len() == 1 {
            return Self::map_archivo_pagos(&archivos[0], &periodo);
        }

        let tam_bloque = Self::tamano_bloque(archivos.len());
        let parciales: Vec<Result<ReporteMensual, ErrorPersistencia>> = thread::scope(|scope| {
            let mut handles = Vec::new();
            for bloque in archivos.chunks(tam_bloque) {
                let periodo_ref = periodo.as_str();
                handles.push(scope.spawn(move || {
                    let mut parcial = ReporteMensual::vacio(periodo_ref);
                    for ruta in bloque {
                        parcial.combinar(Self::map_archivo_pagos(ruta, periodo_ref)?);
                    }
                    Ok(parcial)
                }));
            }
            handles
                .into_iter()
                .map(|handle| {
                    handle
                        .join()
                        .unwrap_or(Err(ErrorPersistencia::LockEnvenenado))
                })
                .collect()
        });

        let mut total = ReporteMensual::vacio(periodo);
        for parcial in parciales {
            total.combinar(parcial?);
        }
        Ok(total)
    }

    /// Calcula cuántos archivos procesa cada worker para acotar hilos a los núcleos disponibles.
    fn tamano_bloque(total_archivos: usize) -> usize {
        let workers = thread::available_parallelism()
            .map(usize::from)
            .unwrap_or(1)
            .min(total_archivos)
            .max(1);
        total_archivos.div_ceil(workers)
    }

    /// Fase Map en streaming de un archivo de ventas diario.
    ///
    /// Tolera una última línea truncada o corrupta (por ejemplo, tras `kill -9` a mitad de
    /// escritura), mientras que corrupción intermedia devuelve [`ErrorPersistencia::Deserializacion`].
    fn map_archivo_ventas(ruta: &Path, fecha: &str) -> Result<ReporteDiario, ErrorPersistencia> {
        let mut reporte = ReporteDiario::vacio(fecha);
        reporte.archivos_procesados = 1;

        Self::recorrer_jsonl_tolerante_cola(ruta, |venta: RegistroVentaDiaria| {
            let entradas = u64::try_from(venta.asientos.len()).unwrap_or(u64::MAX);
            reporte.ventas_totales = reporte.ventas_totales.saturating_add(1);
            reporte.entradas_totales = reporte.entradas_totales.saturating_add(entradas);
            reporte.recaudacion_total = reporte.recaudacion_total.saturating_add(venta.monto);

            let resumen = reporte
                .por_evento
                .entry(venta.evento_id)
                .or_insert_with(|| ResumenEventoDiario {
                    evento_id: venta.evento_id,
                    ..ResumenEventoDiario::default()
                });
            resumen.ventas_concretadas = resumen.ventas_concretadas.saturating_add(1);
            resumen.entradas_vendidas = resumen.entradas_vendidas.saturating_add(entradas);
            resumen.recaudacion_total = resumen.recaudacion_total.saturating_add(venta.monto);
        })?;

        Ok(reporte)
    }

    /// Fase Map en streaming de un archivo de pagos mensual.
    ///
    /// Tolera una última línea truncada o corrupta y evita alocar `String` por línea cuando la
    /// clave de estado ya existe en el mapa.
    fn map_archivo_pagos(ruta: &Path, periodo: &str) -> Result<ReporteMensual, ErrorPersistencia> {
        let mut reporte = ReporteMensual::vacio(periodo);
        reporte.archivos_procesados = 1;

        Self::recorrer_jsonl_tolerante_cola(ruta, |pago: RegistroPagoBatch| {
            let clave_estado = nombre_estado_pago(&pago.estado);
            reporte.operaciones_totales = reporte.operaciones_totales.saturating_add(1);
            reporte.monto_total_general = reporte.monto_total_general.saturating_add(pago.monto);

            if let Some(resumen) = reporte.por_estado.get_mut(clave_estado) {
                resumen.cantidad_operaciones = resumen.cantidad_operaciones.saturating_add(1);
                resumen.monto_total = resumen.monto_total.saturating_add(pago.monto);
            } else {
                let resumen = reporte
                    .por_estado
                    .entry(clave_estado.to_owned())
                    .or_default();
                resumen.cantidad_operaciones = resumen.cantidad_operaciones.saturating_add(1);
                resumen.monto_total = resumen.monto_total.saturating_add(pago.monto);
            }
        })?;

        Ok(reporte)
    }

    /// Lee un archivo NDJSON en streaming tolerando únicamente una cola final truncada o corrupta.
    fn recorrer_jsonl_tolerante_cola<T: serde::de::DeserializeOwned>(
        ruta: &Path,
        mut al_leer: impl FnMut(T),
    ) -> Result<(), ErrorPersistencia> {
        let archivo = File::open(ruta)?;
        let mut lector = BufReader::new(archivo);
        let mut linea_bytes = Vec::new();
        let mut num_linea: usize = 0;
        let mut error_pendiente: Option<(usize, String)> = None;

        loop {
            linea_bytes.clear();
            if lector.read_until(b'\n', &mut linea_bytes)? == 0 {
                break;
            }
            num_linea += 1;

            if let Some((linea_err, detalle)) = error_pendiente.take() {
                return Err(ErrorPersistencia::Deserializacion {
                    linea: linea_err,
                    detalle,
                });
            }

            let texto = match std::str::from_utf8(&linea_bytes) {
                Ok(s) => s.trim(),
                Err(error) => {
                    error_pendiente = Some((num_linea, format!("UTF-8 inválido: {error}")));
                    continue;
                }
            };
            if texto.is_empty() {
                continue;
            }
            match serde_json::from_str::<T>(texto) {
                Ok(valor) => al_leer(valor),
                Err(error) => {
                    error_pendiente = Some((num_linea, error.to_string()));
                }
            }
        }

        Ok(())
    }

    /// Busca archivos `.jsonl` con el prefijo indicado o con nombre exacto si `nombre_exacto` está presente.
    fn buscar_archivos_por_prefijo(
        directorio: impl AsRef<Path>,
        prefijo: &str,
        nombre_exacto: Option<&str>,
    ) -> Result<Vec<PathBuf>, ErrorPersistencia> {
        let dir = directorio.as_ref();
        if !dir.exists() {
            return Ok(Vec::new());
        }

        let mut rutas = Vec::new();
        for entrada in fs::read_dir(dir)? {
            let entrada = entrada?;
            let path = entrada.path();
            if !path.is_file() {
                continue;
            }
            let Some(nombre) = path.file_name().and_then(|n| n.to_str()) else {
                continue;
            };
            let coincide = match nombre_exacto {
                Some(esperado) => nombre == esperado,
                None => nombre.starts_with(prefijo) && nombre.ends_with(".jsonl"),
            };
            if coincide {
                rutas.push(path);
            }
        }
        rutas.sort();
        Ok(rutas)
    }
}

/// Nombre canónico del estado de pago para el agrupamiento del reporte mensual.
fn nombre_estado_pago(estado: &EstadoPago) -> &'static str {
    match estado {
        EstadoPago::Aprobado => "Aprobado",
        EstadoPago::Rechazado => "Rechazado",
        EstadoPago::ErrorServicio => "ErrorServicio",
    }
}
