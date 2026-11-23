//! Terminal de analytics: consulta cada tanto las métricas en vivo del nodo y las muestra.
//!
//! # Ejemplos de uso
//! ```text
//! cargo run --bin cliente_analytics -- --direccion 127.0.0.1:8084
//! cargo run --bin cliente_analytics -- --direccion 127.0.0.1:8084 --intervalo-ms 500
//! cargo run --bin cliente_analytics -- --direccion 127.0.0.1:8084 --una-vez
//! ```

use std::env;
use std::process::ExitCode;
use std::thread;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tp_besteffort::constantes::{HOST_LOCAL_LOOPBACK, PUERTO_NODO_BACKEND_DEFAULT};
use tp_besteffort::red::ClienteAnalytics;

/// Tiempo máximo, en milisegundos, que se espera cada paso de una consulta.
const TIMEOUT_MS: u64 = 3_000;

/// Intervalo entre consultas si no se indica otro, en milisegundos.
const INTERVALO_MS_DEFAULT: u64 = 1_000;

/// Parámetros de ejecución de la terminal de analytics.
struct Opciones {
    direccion: String,
    intervalo: Duration,
    una_vez: bool,
}

impl Opciones {
    /// Interpreta los argumentos de línea de comandos.
    fn desde_argumentos(args: &[String]) -> Result<Self, String> {
        let mut opciones = Self {
            direccion: format!("{HOST_LOCAL_LOOPBACK}:{PUERTO_NODO_BACKEND_DEFAULT}"),
            intervalo: Duration::from_millis(INTERVALO_MS_DEFAULT),
            una_vez: false,
        };
        let mut indice = 1;
        while indice < args.len() {
            match args[indice].as_str() {
                "--direccion" => {
                    opciones.direccion = valor(args, indice, "--direccion")?.to_owned();
                    indice += 2;
                }
                "--intervalo-ms" => {
                    let ms: u64 = valor(args, indice, "--intervalo-ms")?
                        .parse()
                        .map_err(|error| format!("Valor inválido para --intervalo-ms: {error}"))?;
                    if ms == 0 {
                        return Err(String::from("--intervalo-ms debe ser mayor que cero"));
                    }
                    opciones.intervalo = Duration::from_millis(ms);
                    indice += 2;
                }
                "--una-vez" => {
                    opciones.una_vez = true;
                    indice += 1;
                }
                "--ayuda" | "-h" => return Err(uso()),
                otro => return Err(format!("Argumento desconocido: {otro}\n\n{}", uso())),
            }
        }
        Ok(opciones)
    }
}

/// Valor que sigue a la opción en la posición `indice`.
fn valor<'a>(args: &'a [String], indice: usize, nombre: &str) -> Result<&'a str, String> {
    args.get(indice + 1)
        .map(String::as_str)
        .ok_or_else(|| format!("Falta el valor luego de {nombre}"))
}

/// Texto de ayuda.
fn uso() -> String {
    String::from(
        "Uso: cliente_analytics [--direccion HOST:PUERTO] [--intervalo-ms N] [--una-vez]\n\
         \x20 --direccion     nodo backend a consultar (por defecto 127.0.0.1:8080)\n\
         \x20 --intervalo-ms  milisegundos entre consultas (por defecto 1000)\n\
         \x20 --una-vez       consulta una sola vez y termina",
    )
}

/// Hora UTC del día (`HH:MM:SS`) para encabezar cada consulta.
fn hora_utc() -> String {
    let segundos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|desde_epoca| desde_epoca.as_secs())
        .unwrap_or(0);
    let del_dia = segundos % 86_400;
    format!(
        "{:02}:{:02}:{:02}",
        del_dia / 3_600,
        del_dia % 3_600 / 60,
        del_dia % 60
    )
}

/// Consulta una vez o en lazo, según las opciones.
fn main() -> ExitCode {
    let args: Vec<String> = env::args().collect();
    let opciones = match Opciones::desde_argumentos(&args) {
        Ok(opciones) => opciones,
        Err(mensaje) => {
            eprintln!("{mensaje}");
            return ExitCode::from(2);
        }
    };
    let mut cliente = ClienteAnalytics::nuevo(
        opciones.direccion.clone(),
        Duration::from_millis(TIMEOUT_MS),
    );

    loop {
        match cliente.consultar() {
            Ok(analytics) => {
                println!(
                    "=== Analytics {} UTC | nodo {} ===",
                    hora_utc(),
                    cliente.direccion()
                );
                println!("{}", ClienteAnalytics::formatear(&analytics));
            }
            Err(error) if opciones.una_vez => {
                eprintln!("{error}");
                return ExitCode::FAILURE;
            }
            // En modo continuo un nodo caído o reiniciándose no corta la terminal: se avisa
            // y se vuelve a intentar en la próxima vuelta.
            Err(error) => eprintln!("[{} UTC] {error}", hora_utc()),
        }
        if opciones.una_vez {
            return ExitCode::SUCCESS;
        }
        thread::sleep(opciones.intervalo);
    }
}
