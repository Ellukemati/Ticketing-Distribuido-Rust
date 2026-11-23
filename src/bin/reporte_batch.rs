//! Binario CLI para ejecutar los procesos batch impositivos (diario y mensual).
//!
//! # Ejemplos de uso
//! ```text
//! cargo run --bin reporte_batch -- --tipo diario --fecha 2026-11-22 --dir data --salida data/reporte_diario.csv
//! cargo run --bin reporte_batch -- --tipo mensual --periodo 2026-11 --dir data --formato json --salida data/reporte_mensual.json
//! cargo run --bin reporte_batch -- --tipo mensual --entrada logs/pagos_mes.jsonl
//! ```

use std::env;
use std::path::PathBuf;
use tp_besteffort::constantes::{DIR_DATOS_DEFAULT, RUTA_LOG_PAGOS_DEFAULT};
use tp_besteffort::persistencia::ProcesadorBatch;

/// Parámetros de ejecución del binario `reporte_batch`.
struct OpcionesBatch {
    tipo: String,
    fecha: Option<String>,
    periodo: Option<String>,
    directorio: PathBuf,
    entradas: Vec<PathBuf>,
    salida: Option<PathBuf>,
    formato: String,
}

impl OpcionesBatch {
    /// Parsea los argumentos de línea de comandos del proceso batch.
    fn desde_argumentos(args: &[String]) -> Result<Self, String> {
        let mut opciones = Self {
            tipo: String::new(),
            fecha: None,
            periodo: None,
            directorio: PathBuf::from(DIR_DATOS_DEFAULT),
            entradas: Vec::new(),
            salida: None,
            formato: String::from("csv"),
        };

        let mut i = 1;
        while i < args.len() {
            match args[i].as_str() {
                "--tipo" => {
                    opciones.tipo = tomar_valor(args, i, "--tipo")?.to_lowercase();
                    i += 2;
                }
                "--fecha" => {
                    opciones.fecha = Some(tomar_valor(args, i, "--fecha")?.to_owned());
                    i += 2;
                }
                "--periodo" => {
                    opciones.periodo = Some(tomar_valor(args, i, "--periodo")?.to_owned());
                    i += 2;
                }
                "--dir" => {
                    opciones.directorio = PathBuf::from(tomar_valor(args, i, "--dir")?);
                    i += 2;
                }
                "--entrada" => {
                    opciones
                        .entradas
                        .push(PathBuf::from(tomar_valor(args, i, "--entrada")?));
                    i += 2;
                }
                "--salida" => {
                    opciones.salida = Some(PathBuf::from(tomar_valor(args, i, "--salida")?));
                    i += 2;
                }
                "--formato" => {
                    opciones.formato = tomar_valor(args, i, "--formato")?.to_lowercase();
                    i += 2;
                }
                "--ayuda" | "-h" => {
                    return Err(uso_cli());
                }
                otro => {
                    return Err(format!("Argumento desconocido: {otro}\n\n{}", uso_cli()));
                }
            }
        }

        if opciones.tipo != "diario" && opciones.tipo != "mensual" {
            return Err(format!(
                "Debe indicar --tipo diario o --tipo mensual\n\n{}",
                uso_cli()
            ));
        }
        if opciones.formato != "csv" && opciones.formato != "json" {
            return Err(String::from("El formato debe ser 'csv' o 'json'"));
        }

        Ok(opciones)
    }
}

/// Punto de entrada del proceso batch impositivo diario y mensual.
fn main() -> Result<(), String> {
    let args: Vec<String> = env::args().collect();
    let opciones = OpcionesBatch::desde_argumentos(&args)?;

    if opciones.tipo == "diario" {
        ejecutar_diario(&opciones)
    } else {
        ejecutar_mensual(&opciones)
    }
}

/// Ejecuta el reporte batch diario de ventas concretadas.
fn ejecutar_diario(opciones: &OpcionesBatch) -> Result<(), String> {
    let archivos = if !opciones.entradas.is_empty() {
        opciones.entradas.clone()
    } else {
        ProcesadorBatch::buscar_archivos_ventas(&opciones.directorio, opciones.fecha.as_deref())
            .map_err(|e| e.to_string())?
    };

    let etiqueta = opciones
        .fecha
        .clone()
        .unwrap_or_else(|| String::from("todas"));
    let reporte =
        ProcesadorBatch::generar_reporte_diario(&archivos, etiqueta).map_err(|e| e.to_string())?;

    print!("{}", reporte.formatear_resumen());

    if let Some(ruta_salida) = &opciones.salida {
        if opciones.formato == "json" {
            reporte.exportar_json(ruta_salida)
        } else {
            reporte.exportar_csv(ruta_salida)
        }
        .map_err(|e| e.to_string())?;
        println!("Reporte diario exportado en {}", ruta_salida.display());
    }

    Ok(())
}

/// Ejecuta el reporte batch mensual de operaciones de pago agrupadas por estado final.
fn ejecutar_mensual(opciones: &OpcionesBatch) -> Result<(), String> {
    let archivos = if !opciones.entradas.is_empty() {
        opciones.entradas.clone()
    } else {
        let mut encontrados = ProcesadorBatch::buscar_archivos_pagos(
            &opciones.directorio,
            opciones.periodo.as_deref(),
        )
        .map_err(|e| e.to_string())?;
        if encontrados.is_empty() && opciones.periodo.is_none() {
            let fallback = PathBuf::from(RUTA_LOG_PAGOS_DEFAULT);
            if fallback.exists() {
                encontrados.push(fallback);
            }
        }
        encontrados
    };

    let etiqueta = opciones
        .periodo
        .clone()
        .unwrap_or_else(|| String::from("todos"));
    let reporte =
        ProcesadorBatch::generar_reporte_mensual(&archivos, etiqueta).map_err(|e| e.to_string())?;

    print!("{}", reporte.formatear_resumen());

    if let Some(ruta_salida) = &opciones.salida {
        if opciones.formato == "json" {
            reporte.exportar_json(ruta_salida)
        } else {
            reporte.exportar_csv(ruta_salida)
        }
        .map_err(|e| e.to_string())?;
        println!("Reporte mensual exportado en {}", ruta_salida.display());
    }

    Ok(())
}

/// Obtiene el valor asociado a una opción CLI en `args[indice]`.
fn tomar_valor<'a>(args: &'a [String], indice: usize, flag: &str) -> Result<&'a str, String> {
    args.get(indice + 1)
        .map(String::as_str)
        .ok_or_else(|| format!("Falta el valor luego de {flag}"))
}

/// Texto de ayuda de línea de comandos.
fn uso_cli() -> String {
    String::from(
        "Uso: reporte_batch --tipo <diario|mensual> [OPCIONES]\n\
         Opciones:\n\
         \t--fecha <YYYY-MM-DD>   Filtra archivo ventas_YYYY_MM_DD.jsonl (modo diario)\n\
         \t--periodo <YYYY-MM>    Filtra archivo pagos_YYYY_MM.jsonl (modo mensual)\n\
         \t--dir <ruta>           Directorio de logs NDJSON (por defecto: data)\n\
         \t--entrada <archivo>    Archivo NDJSON explícito (puede repetirse)\n\
         \t--salida <archivo>     Ruta del reporte exportado (CSV o JSON)\n\
         \t--formato <csv|json>   Formato de exportación (por defecto: csv)",
    )
}
