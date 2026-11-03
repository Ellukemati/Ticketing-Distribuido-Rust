//! Resume el CSV de corridas del benchmark de concurrencia en tablas de Markdown.
//!
//! Uso: `resumir_benchmark ARCHIVO.csv [SALIDA.md]`. Sin `SALIDA.md`, imprime por consola.

use std::process::ExitCode;
use tp_besteffort::benchmark::resumen::{resumir_csv, ErrorResumen};

/// Lee el CSV, lo resume y lo escribe donde se pidió.
fn ejecutar(args: &[String]) -> Result<(), ErrorResumen> {
    let entrada = args.first().ok_or_else(|| {
        ErrorResumen::Archivo("uso: resumir_benchmark ARCHIVO.csv [SALIDA.md]".to_owned())
    })?;
    let csv = std::fs::read_to_string(entrada)
        .map_err(|error| ErrorResumen::Archivo(format!("no se pudo leer {entrada}: {error}")))?;
    let resumen = resumir_csv(&csv)?;
    match args.get(1) {
        Some(salida) => std::fs::write(salida, resumen).map_err(|error| {
            ErrorResumen::Archivo(format!("no se pudo escribir {salida}: {error}"))
        }),
        None => {
            print!("{resumen}");
            Ok(())
        }
    }
}

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    match ejecutar(&args) {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("error: {error}");
            ExitCode::from(error.codigo_salida())
        }
    }
}
