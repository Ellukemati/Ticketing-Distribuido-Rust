//! Resumen en Markdown de las corridas del benchmark de analytics.

use super::resultado_analytics::ResultadoAnalytics;
use crate::benchmark::concurrencia::Variante;
use crate::benchmark::resumen::Estadisticas;
use std::collections::BTreeMap;

/// Corridas de un mismo tamaño de evento, por (orden de la variante, cache_ms, lectores, pausa).
type PorCombinacion<'a> = BTreeMap<(usize, u64, usize, u64), Vec<&'a ResultadoAnalytics>>;

/// Arma las tablas, una por escenario `(tamaño, vendidas_previas)`, con la mediana de las
/// repeticiones de cada combinación y cuánto cae la venta respecto de la misma variante sin lectores.
pub fn resumir(resultados: &[ResultadoAnalytics]) -> String {
    let mut por_escenario: BTreeMap<(u32, u32), PorCombinacion<'_>> = BTreeMap::new();
    for resultado in resultados {
        let clave = (
            orden(resultado.config.variante),
            resultado.config.cache_ms,
            resultado.config.lectores,
            resultado.config.pausa_lector_us,
        );
        por_escenario
            .entry((
                resultado.config.capacidad(),
                resultado.config.vendidas_previas,
            ))
            .or_default()
            .entry(clave)
            .or_default()
            .push(resultado);
    }

    let mut salida = String::from("# Resumen del benchmark de analytics\n\n");
    salida.push_str(&format!(
        "Corridas totales: {}. Cada celda es la mediana de las repeticiones de una combinación. \
         \"Caída\" compara el throughput de ventas contra la misma variante sin lectores. \
         Con pausa 0 cada lector consulta sin parar (el peor caso); con pausa mayor consulta \
         una vez por esa cantidad de microsegundos. \"Núcleos medios\" es la CPU de todos los \
         hilos dividida por la duración de la ventana.\n",
        resultados.len()
    ));
    for ((asientos, vendidas_previas), combinaciones) in &por_escenario {
        if *vendidas_previas == 0 {
            salida.push_str(&format!("\n## Evento de {asientos} asientos\n\n"));
        } else {
            salida.push_str(&format!(
                "\n## Evento de {asientos} asientos ({vendidas_previas} vendidas previas)\n\n"
            ));
        }
        salida.push_str(&tabla(combinaciones));
    }
    salida
}

/// Orden en que se listan las variantes.
fn orden(variante: Variante) -> usize {
    match variante {
        Variante::Mutex => 0,
        Variante::Mpsc => 1,
        Variante::Desacoplado => 2,
        Variante::Referencia => 3,
    }
}

/// Tabla de un tamaño de evento.
fn tabla(combinaciones: &PorCombinacion<'_>) -> String {
    let mut tabla = String::from(
        "| Variante | Lectores | Pausa (µs) | Ventas/s | Caída | Ventas p99 (µs) | \
         Consultas/s | Consulta p50 (µs) | Consulta p99 (µs) | Núcleos medios |\n\
         | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- |\n",
    );
    for (&(orden_variante, cache_ms, lectores, pausa), corridas) in combinaciones {
        let mediana = |extraer: &dyn Fn(&ResultadoAnalytics) -> Option<f64>| -> Option<f64> {
            let valores: Vec<f64> = corridas.iter().filter_map(|c| extraer(c)).collect();
            Estadisticas::desde(&valores).map(|e| e.mediana)
        };
        let ventas = mediana(&|c| Some(c.ventas_ops_s));
        let base = combinaciones
            .get(&(orden_variante, cache_ms, 0, 0))
            .and_then(|sin_lectores| {
                let valores: Vec<f64> = sin_lectores.iter().map(|c| c.ventas_ops_s).collect();
                Estadisticas::desde(&valores).map(|e| e.mediana)
            });
        let caida = match (ventas, base) {
            (Some(_), _) if lectores == 0 => String::from("base"),
            (Some(v), Some(b)) if b > 0.0 => format!("{:+.1} %", (v / b - 1.0) * 100.0),
            _ => String::from("n/d"),
        };
        let nucleos = mediana(&|c| {
            c.cpu_ventana_ms
                .map(|ms| ms / 1000.0 / c.duracion_s.max(f64::EPSILON))
        });
        let variante = corridas
            .first()
            .map(|c| c.config.etiqueta_variante())
            .unwrap_or_else(|| String::from("?"));
        tabla.push_str(&format!(
            "| {variante} | {lectores} | {pausa} | {} | {caida} | {} | {} | {} | {} | {} |\n",
            celda(ventas, 0),
            celda(mediana(&|c| Some(c.ventas_p99_ns as f64 / 1000.0)), 2),
            celda(mediana(&|c| Some(c.consultas_s)), 0),
            celda(mediana(&|c| Some(c.consulta_p50_ns as f64 / 1000.0)), 2),
            celda(mediana(&|c| Some(c.consulta_p99_ns as f64 / 1000.0)), 2),
            celda(nucleos, 1),
        ));
    }
    tabla
}

/// Valor con `decimales`, o `n/d` si no hay.
fn celda(valor: Option<f64>, decimales: usize) -> String {
    valor.map_or_else(|| String::from("n/d"), |v| format!("{v:.decimales$}"))
}
