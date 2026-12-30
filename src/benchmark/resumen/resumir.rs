//! Armado del resumen en Markdown a partir del CSV de corridas.

use super::corrida_medida::CorridaMedida;
use super::error_resumen::ErrorResumen;
use super::estadisticas::Estadisticas;
use std::collections::BTreeMap;

/// Texto de las celdas sin dato (columna ausente o vacía).
const SIN_DATO: &str = "n/d";

/// Corridas de una sección, por (hilos, orden de la variante, nombre de la variante).
type PorCombinacion = BTreeMap<(usize, usize, String), Vec<CorridaMedida>>;

/// Resume un CSV de corridas en tablas de Markdown, una sección por escenario y cantidad de
/// llamadas, con las estadísticas de las repeticiones de cada combinación.
///
/// El CSV es el que escribe `scripts/correr_benchmark_concurrencia.sh`: la primera línea
/// son los nombres de las columnas y cada línea siguiente, una corrida.
pub fn resumir_csv(csv: &str) -> Result<String, ErrorResumen> {
    let mut lineas = csv
        .lines()
        .enumerate()
        .filter(|(_, linea)| !linea.trim().is_empty());
    let (_, encabezado) = lineas
        .next()
        .ok_or_else(|| ErrorResumen::Formato("el archivo está vacío".to_owned()))?;
    let encabezado: Vec<&str> = encabezado.split(',').collect();

    let mut secciones: BTreeMap<(String, usize), PorCombinacion> = BTreeMap::new();
    let mut total = 0;
    for (indice, linea) in lineas {
        let campos: Vec<&str> = linea.split(',').collect();
        let corrida = CorridaMedida::desde_registro(&encabezado, &campos, indice + 1)?;
        let clave = (
            corrida.hilos,
            orden_de_variante(&corrida.variante),
            corrida.variante.clone(),
        );
        secciones
            .entry((corrida.escenario.clone(), corrida.llamadas_objetivo))
            .or_default()
            .entry(clave)
            .or_default()
            .push(corrida);
        total += 1;
    }
    if total == 0 {
        return Err(ErrorResumen::Formato(
            "el archivo no tiene corridas".to_owned(),
        ));
    }

    let mut salida = String::from("# Resumen del benchmark de concurrencia\n\n");
    salida.push_str(&introduccion(total, &secciones));
    for ((escenario, llamadas), combinaciones) in &secciones {
        salida.push_str(&format!(
            "\n## {}, {} llamadas\n\n",
            nombre_de_escenario(escenario),
            llamadas
        ));
        salida.push_str("### Rendimiento\n\n");
        salida.push_str(&tabla_de_rendimiento(combinaciones));
        salida.push_str("\n### Recursos durante la ventana\n\n");
        salida.push_str(&tabla_de_recursos(combinaciones));
    }
    Ok(salida)
}

/// Párrafo inicial: cuántas corridas hay y cómo leer las tablas.
fn introduccion(total: usize, secciones: &BTreeMap<(String, usize), PorCombinacion>) -> String {
    let repeticiones = secciones
        .values()
        .flat_map(|combinaciones| combinaciones.values())
        .map(Vec::len);
    let minimo = repeticiones.clone().min().unwrap_or(0);
    let maximo = repeticiones.max().unwrap_or(0);
    let por_combinacion = if minimo == maximo {
        format!("{minimo}")
    } else {
        format!("entre {minimo} y {maximo}")
    };
    format!(
        "Corridas totales: {total}. Repeticiones por combinación: {por_combinacion}.\n\n\
         Cada celda resume las repeticiones de una combinación. La desviación es la \
         desviación estándar muestral. La CPU, los cambios de contexto y la memoria pico \
         corresponden solo a la ventana medida (la preparación y la verificación quedan \
         afuera); \"Memoria proceso\" es el pico del proceso completo según \
         `/usr/bin/time -v`, como contraste. \"Núcleos medios\" es la CPU consumida dividida \
         por la duración de la ventana. `n/d` indica que el dato no se pudo medir.\n"
    )
}

/// Tabla de throughput y latencias de una sección.
fn tabla_de_rendimiento(combinaciones: &PorCombinacion) -> String {
    let mut tabla = String::from(
        "| Variante | Hilos | Corridas | Throughput media (ops/s) | Throughput mediana | \
         Throughput mín | Throughput máx | Desv. | p50 media (µs) | p99 media (µs) | \
         p99 mediana (µs) |\n\
         | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- |\n",
    );
    for ((hilos, _, variante), corridas) in combinaciones {
        let throughput = serie(corridas, |c| c.valor("throughput_ops_s"));
        let p50 = serie(corridas, |c| c.valor("lat_p50_ns").map(a_microsegundos));
        let p99 = serie(corridas, |c| c.valor("lat_p99_ns").map(a_microsegundos));
        tabla.push_str(&fila(&[
            variante.clone(),
            hilos.to_string(),
            corridas.len().to_string(),
            celda(throughput.map(|e| e.media), 0),
            celda(throughput.map(|e| e.mediana), 0),
            celda(throughput.map(|e| e.minimo), 0),
            celda(throughput.map(|e| e.maximo), 0),
            celda(throughput.map(|e| e.desviacion), 0),
            celda(p50.map(|e| e.media), 3),
            celda(p99.map(|e| e.media), 3),
            celda(p99.map(|e| e.mediana), 3),
        ]));
    }
    tabla
}

/// Tabla de CPU, cambios de contexto y memoria de una sección.
fn tabla_de_recursos(combinaciones: &PorCombinacion) -> String {
    let mut tabla = String::from(
        "| Variante | Hilos | CPU media (ms) | CPU mediana (ms) | Núcleos medios | \
         Memoria pico media (MB) | Memoria pico mediana (MB) | Ctx voluntarios media | \
         Ctx involuntarios media | Memoria proceso media (MB) |\n\
         | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- |\n",
    );
    for ((hilos, _, variante), corridas) in combinaciones {
        let cpu = serie(corridas, |c| c.valor("cpu_ventana_ms"));
        let nucleos = serie(corridas, |c| {
            let (cpu, duracion) = (c.valor("cpu_ventana_ms")?, c.valor("duracion_s")?);
            (duracion > 0.0).then_some(cpu / (duracion * 1000.0))
        });
        let memoria = serie(corridas, |c| {
            c.valor("rss_pico_ventana_kb").map(a_megabytes)
        });
        let voluntarios = serie(corridas, |c| c.valor("ctx_voluntarios_ventana"));
        let involuntarios = serie(corridas, |c| c.valor("ctx_involuntarios_ventana"));
        let proceso = serie(corridas, |c| c.valor("rss_proceso_kb").map(a_megabytes));
        tabla.push_str(&fila(&[
            variante.clone(),
            hilos.to_string(),
            celda(cpu.map(|e| e.media), 1),
            celda(cpu.map(|e| e.mediana), 1),
            celda(nucleos.map(|e| e.media), 2),
            celda(memoria.map(|e| e.media), 1),
            celda(memoria.map(|e| e.mediana), 1),
            celda(voluntarios.map(|e| e.media), 0),
            celda(involuntarios.map(|e| e.media), 0),
            celda(proceso.map(|e| e.media), 1),
        ]));
    }
    tabla
}

/// Estadísticas de la métrica que `extraer` saca de cada corrida (las que no la tienen se omiten).
fn serie(
    corridas: &[CorridaMedida],
    extraer: impl Fn(&CorridaMedida) -> Option<f64>,
) -> Option<Estadisticas> {
    let valores: Vec<f64> = corridas.iter().filter_map(extraer).collect();
    Estadisticas::desde(&valores)
}

/// Una fila de tabla de Markdown.
fn fila(celdas: &[String]) -> String {
    format!("| {} |\n", celdas.join(" | "))
}

/// Un número con `decimales`, o `n/d` si falta.
fn celda(valor: Option<f64>, decimales: usize) -> String {
    valor.map_or_else(|| SIN_DATO.to_owned(), |v| format!("{v:.decimales$}"))
}

/// Pasa nanosegundos a microsegundos.
fn a_microsegundos(nanosegundos: f64) -> f64 {
    nanosegundos / 1000.0
}

/// Pasa KiB a MiB.
fn a_megabytes(kilobytes: f64) -> f64 {
    kilobytes / 1024.0
}

/// Posición de una variante en las tablas: primero los motores, al final la referencia.
fn orden_de_variante(variante: &str) -> usize {
    match variante {
        "mutex" => 0,
        "mpsc" => 1,
        "desacoplado" => 2,
        "referencia" => 3,
        _ => 4,
    }
}

/// Nombre legible de un escenario.
fn nombre_de_escenario(escenario: &str) -> String {
    match escenario {
        "e1" => "E1: evento caliente".to_owned(),
        "e2" => "E2: eventos repartidos".to_owned(),
        otro => otro.to_owned(),
    }
}
