//! Terminal de analytics: consulta cada tanto las métricas en vivo del nodo y las muestra.
//!
//! # Ejemplos de uso
//! ```text
//! cargo run --bin cliente_analytics -- --config config.ini
//! cargo run --bin cliente_analytics -- --direccion 127.0.0.1:8080,127.0.0.1:8082
//! cargo run --bin cliente_analytics -- --config config.ini --intervalo-ms 500
//! cargo run --bin cliente_analytics -- --direccion 127.0.0.1:8084 --una-vez
//! ```

use std::env;
use std::io::{self, IsTerminal, Write};
use std::process::ExitCode;
use std::thread;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tp_besteffort::constantes::{HOST_LOCAL_LOOPBACK, PUERTO_NODO_BACKEND_DEFAULT};
use tp_besteffort::red::{ClienteAnalytics, ConfigRed};

/// Tiempo máximo, en milisegundos, que se espera cada paso de una consulta.
const TIMEOUT_MS: u64 = 3_000;

/// Intervalo entre consultas si no se indica otro, en milisegundos.
const INTERVALO_MS_DEFAULT: u64 = 1_000;

/// Parámetros de ejecución de la terminal de analytics.
struct Opciones {
    /// Nodos a consultar: el primero es por el que se empieza y los demás son alternativas.
    direcciones: Vec<String>,
    intervalo: Duration,
    una_vez: bool,
    limpiar: bool,
}

impl Opciones {
    /// Interpreta los argumentos de línea de comandos.
    fn desde_argumentos(args: &[String]) -> Result<Self, String> {
        let mut opciones = Self {
            direcciones: Vec::new(),
            intervalo: Duration::from_millis(INTERVALO_MS_DEFAULT),
            una_vez: false,
            limpiar: false,
        };
        let mut indice = 1;
        while indice < args.len() {
            match args[indice].as_str() {
                "--direccion" => {
                    let lista = valor(args, indice, "--direccion")?;
                    opciones.direcciones.extend(
                        lista
                            .split(',')
                            .map(str::trim)
                            .filter(|direccion| !direccion.is_empty())
                            .map(String::from),
                    );
                    indice += 2;
                }
                "--config" => {
                    let ruta = valor(args, indice, "--config")?;
                    opciones.direcciones.extend(nodos_del_archivo(ruta)?);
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
                "--limpiar" => {
                    opciones.limpiar = true;
                    indice += 1;
                }
                "--ayuda" | "-h" => return Err(uso()),
                otro => return Err(format!("Argumento desconocido: {otro}\n\n{}", uso())),
            }
        }
        if opciones.direcciones.is_empty() {
            opciones.direcciones.push(format!(
                "{HOST_LOCAL_LOOPBACK}:{PUERTO_NODO_BACKEND_DEFAULT}"
            ));
        }
        Ok(opciones)
    }
}

/// Direcciones de clientes de todos los nodos del archivo de configuración, del id mayor al menor.
///
/// El de mayor id va primero porque es el líder mientras esté vivo.
fn nodos_del_archivo(ruta: &str) -> Result<Vec<String>, String> {
    let mut nodos = ConfigRed::nodos_cluster_desde_archivo(ruta)?;
    if nodos.is_empty() {
        return Err(format!("El archivo {ruta} no define nodos en [cluster]"));
    }
    nodos.sort_by_key(|nodo| std::cmp::Reverse(nodo.id));
    Ok(nodos.iter().map(|nodo| nodo.direccion_clientes()).collect())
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
        "Uso: cliente_analytics [--config ARCHIVO] [--direccion HOST:PUERTO[,HOST:PUERTO...]]\n\
         \x20                       [--intervalo-ms N] [--una-vez]\n\
         \x20 --config        archivo con los nodos del cluster (por ejemplo config.ini)\n\
         \x20 --direccion     nodo(s) a consultar, separados por coma (por defecto 127.0.0.1:8080)\n\
         \x20                 si uno no responde, prueba con los demás y sigue al líder\n\
         \x20 --intervalo-ms  milisegundos entre consultas (por defecto 1000)\n\
         \x20 --una-vez       consulta una sola vez y termina\n\
         \x20 --limpiar       limpia la pantalla antes de cada actualización (modo tablero)",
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

/// Colorea el reporte de analytics para terminales interactivas; en pipes devuelve texto plano.
fn colorear_cuerpo(texto: &str, con_color: bool) -> String {
    if !con_color {
        return texto.to_owned();
    }
    let mut salida = String::with_capacity(texto.len() + 128);
    for linea in texto.lines() {
        if linea.starts_with("Evento #") {
            salida.push_str("\x1b[1;93m");
            salida.push_str(linea);
            salida.push_str("\x1b[0m\n");
        } else if linea.trim_start().starts_with("Recaudación:") {
            salida.push_str("\x1b[1;92m");
            salida.push_str(linea);
            salida.push_str("\x1b[0m\n");
        } else if linea.starts_with("Compras de este nodo") {
            salida.push_str("\x1b[1;95m");
            salida.push_str(linea);
            salida.push_str("\x1b[0m\n");
        } else {
            salida.push_str(linea);
            salida.push('\n');
        }
    }
    salida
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
    let con_color = io::stdout().is_terminal();
    let mut direcciones = opciones.direcciones.clone().into_iter();
    let primera = direcciones.next().unwrap_or_default();
    let mut cliente = ClienteAnalytics::nuevo(primera, Duration::from_millis(TIMEOUT_MS))
        .con_alternativas(direcciones.collect());

    loop {
        match cliente.consultar() {
            Ok(analytics) => {
                if opciones.limpiar && !opciones.una_vez {
                    print!("\x1b[2J\x1b[H");
                    let _ = io::stdout().flush();
                }
                if con_color {
                    println!(
                        "\x1b[1;96m=== Analytics {} UTC | nodo {} ===\x1b[0m",
                        hora_utc(),
                        cliente.direccion()
                    );
                } else {
                    println!(
                        "=== Analytics {} UTC | nodo {} ===",
                        hora_utc(),
                        cliente.direccion()
                    );
                }
                println!(
                    "{}",
                    colorear_cuerpo(&ClienteAnalytics::formatear(&analytics), con_color)
                );
            }
            Err(error) if opciones.una_vez => {
                eprintln!("{error}");
                return ExitCode::FAILURE;
            }
            // En modo continuo un nodo caído o reiniciándose no corta la terminal: se avisa
            // y se vuelve a intentar en la próxima vuelta.
            Err(error) => {
                if opciones.limpiar {
                    print!("\x1b[2J\x1b[H");
                    let _ = io::stdout().flush();
                }
                if con_color {
                    eprintln!("\x1b[1;91m[{} UTC] {error}\x1b[0m", hora_utc());
                } else {
                    eprintln!("[{} UTC] {error}", hora_utc());
                }
            }
        }
        if opciones.una_vez {
            return ExitCode::SUCCESS;
        }
        thread::sleep(opciones.intervalo);
    }
}
