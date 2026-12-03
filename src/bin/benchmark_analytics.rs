//! Benchmark de analytics: mide cuánto frena las ventas contestar consultas de analytics.
//!
//! Corre una matriz fija (`mutex`, `mpsc`, `desacoplado` y `desacoplado+cache(250ms)`, eventos
//! de 200, 50.000 y 50.000 con 40.000 vendidas previas, y 0, 1, 4 y 8 lectores sin pausa más
//! 4 lectores con una consulta por milisegundo), repite cada combinación y escribe el resumen
//! en Markdown por salida estándar. Con `--salida` guarda además cada corrida en un CSV.
//!
//! Uso: `benchmark_analytics [--duracion-ms N] [--repeticiones N] [--hilos N]
//! [--salida RUTA.csv] [--rapido]`. `--rapido` hace una sola repetición de 300 ms.

use std::env;
use std::fs;
use std::process::ExitCode;
use tp_besteffort::benchmark::analytics::{
    medir, resumir, ConfiguracionAnalytics, ResultadoAnalytics,
};
use tp_besteffort::benchmark::concurrencia::{ErrorBenchmark, Variante};
use tp_besteffort::constantes::{
    ANALYTICS_DURACION_MS_DEFAULT, ANALYTICS_HILOS_DEFAULT, ANALYTICS_REPETICIONES_DEFAULT,
    ANALYTICS_VENDIDAS_PREVIAS_DEFAULT, CACHE_ANALYTICS_MS_DEFAULT,
};

/// Escenarios `(asientos, vendidas_previas)` que se miden.
///
/// Incluye un evento grande con 40.000 ventas confirmadas (un asiento por pedido) para medir
/// el costo de las consultas cuando el historial de ventas es grande.
const ESCENARIOS: [(u32, u32); 3] = [
    (200, 0),
    (50_000, 0),
    (50_000, ANALYTICS_VENDIDAS_PREVIAS_DEFAULT),
];

/// Configuraciones `(variante, cache_ms)` evaluadas en la matriz.
const MOTORES: [(Variante, u64); 4] = [
    (Variante::Mutex, 0),
    (Variante::Mpsc, 0),
    (Variante::Desacoplado, 0),
    (Variante::Desacoplado, CACHE_ANALYTICS_MS_DEFAULT),
];

/// Lectores y pausa entre consultas (en microsegundos) de cada combinación.
///
/// Sin pausa, cada lector consulta sin parar: es el peor caso. Con 1.000 µs, 4 lectores
/// representan monitores que consultan unas mil veces por segundo cada uno.
const LECTORES: [(usize, u64); 5] = [(0, 0), (1, 0), (4, 0), (8, 0), (4, 1_000)];

/// Parámetros de la ejecución.
struct Opciones {
    duracion_ms: u64,
    repeticiones: usize,
    hilos: usize,
    salida: Option<String>,
}

impl Opciones {
    /// Interpreta los argumentos de la línea de comandos.
    fn desde_argumentos(args: &[String]) -> Result<Self, ErrorBenchmark> {
        let mut opciones = Self {
            duracion_ms: ANALYTICS_DURACION_MS_DEFAULT,
            repeticiones: ANALYTICS_REPETICIONES_DEFAULT,
            hilos: ANALYTICS_HILOS_DEFAULT,
            salida: None,
        };
        let mut pendientes = args.iter();
        while let Some(opcion) = pendientes.next() {
            if opcion == "--rapido" {
                opciones.duracion_ms = 300;
                opciones.repeticiones = 1;
                continue;
            }
            let valor = pendientes
                .next()
                .ok_or_else(|| ErrorBenchmark::Argumentos(format!("falta el valor de {opcion}")))?;
            match opcion.as_str() {
                "--duracion-ms" => opciones.duracion_ms = numero(opcion, valor)?,
                "--repeticiones" => opciones.repeticiones = numero(opcion, valor)?,
                "--hilos" => opciones.hilos = numero(opcion, valor)?,
                "--salida" => opciones.salida = Some(valor.clone()),
                otra => {
                    return Err(ErrorBenchmark::Argumentos(format!(
                        "opción desconocida: {otra}"
                    )))
                }
            }
        }
        if opciones.repeticiones == 0 {
            return Err(ErrorBenchmark::Argumentos(
                "repeticiones debe ser al menos 1".to_owned(),
            ));
        }
        Ok(opciones)
    }
}

/// Interpreta el valor numérico de una opción.
fn numero<T: std::str::FromStr>(opcion: &str, valor: &str) -> Result<T, ErrorBenchmark> {
    valor.parse().map_err(|_| {
        ErrorBenchmark::Argumentos(format!("el valor de {opcion} no es un número: {valor}"))
    })
}

/// Todas las combinaciones de la matriz.
fn combinaciones(opciones: &Opciones) -> Result<Vec<ConfiguracionAnalytics>, ErrorBenchmark> {
    let mut configuraciones = Vec::new();
    for (variante, cache_ms) in MOTORES {
        for (asientos, vendidas_previas) in ESCENARIOS {
            for (lectores, pausa) in LECTORES {
                configuraciones.push(
                    ConfiguracionAnalytics::nuevo(
                        variante,
                        asientos,
                        opciones.hilos,
                        lectores,
                        pausa,
                        opciones.duracion_ms,
                    )?
                    .con_cache_ms(cache_ms)
                    .con_vendidas_previas(vendidas_previas)?,
                );
            }
        }
    }
    Ok(configuraciones)
}

/// Corre la matriz y devuelve todas las corridas.
///
/// Las repeticiones se intercalan (primero una vuelta de todas las combinaciones, después la
/// siguiente) para que una deriva del equipo no favorezca a una combinación en particular.
fn correr(opciones: &Opciones) -> Result<Vec<ResultadoAnalytics>, ErrorBenchmark> {
    let configuraciones = combinaciones(opciones)?;
    let total = configuraciones.len() * opciones.repeticiones;
    let mut resultados = Vec::with_capacity(total);
    for repeticion in 0..opciones.repeticiones {
        for config in &configuraciones {
            let semilla = u64::try_from(repeticion).unwrap_or(0) + 1;
            let config = ConfiguracionAnalytics { semilla, ..*config };
            eprintln!(
                "[{}/{total}] {} | {} asientos ({} vendidas previas) | {} lectores, pausa {} µs",
                resultados.len() + 1,
                config.etiqueta_variante(),
                config.capacidad(),
                config.vendidas_previas,
                config.lectores,
                config.pausa_lector_us
            );
            resultados.push(medir(&config)?);
        }
    }
    Ok(resultados)
}

/// Escribe el CSV con una fila por corrida.
fn guardar_csv(ruta: &str, resultados: &[ResultadoAnalytics]) -> Result<(), ErrorBenchmark> {
    let mut texto = String::from(ResultadoAnalytics::encabezado_csv());
    texto.push('\n');
    for resultado in resultados {
        texto.push_str(&resultado.a_csv());
        texto.push('\n');
    }
    fs::write(ruta, texto)
        .map_err(|error| ErrorBenchmark::Argumentos(format!("no se pudo escribir {ruta}: {error}")))
}

fn main() -> ExitCode {
    let args: Vec<String> = env::args().skip(1).collect();
    let resultado = Opciones::desde_argumentos(&args).and_then(|opciones| {
        let resultados = correr(&opciones)?;
        if let Some(ruta) = &opciones.salida {
            guardar_csv(ruta, &resultados)?;
        }
        Ok(resultados)
    });
    match resultado {
        Ok(resultados) => {
            // El resumen ya termina en salto de línea: `print!` evita una línea en blanco de más.
            print!("{}", resumir(&resultados));
            ExitCode::SUCCESS
        }
        Err(error) => {
            eprintln!("error: {error}");
            ExitCode::from(error.codigo_salida())
        }
    }
}
