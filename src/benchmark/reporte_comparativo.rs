//! Generador de reportes comparativos para benchmarks.

use crate::benchmark::resultado_benchmark::ResultadoBenchmark;

/// Agrupa múltiples resultados de benchmarking y formatea tablas para la consola y la documentación.
#[derive(Debug, Default, Clone)]
pub struct ReporteComparativo {
    resultados: Vec<ResultadoBenchmark>,
}

impl ReporteComparativo {
    /// Inicializa un reporte vacío.
    pub fn nuevo() -> Self {
        Self {
            resultados: Vec::new(),
        }
    }

    /// Añade un resultado medido al reporte comparativo.
    pub fn agregar(&mut self, resultado: ResultadoBenchmark) {
        self.resultados.push(resultado);
    }

    /// Imprime el reporte en la consola en formato tabular estandarizado con bordes estéticos.
    pub fn imprimir_consola(&self) {
        println!("\n┌──────────────────────────────────┬──────────┬─────────────────┬────────────┬──────────┬─────────────┐");
        println!(
            "│ {:<32} │ {:>8} │ {:>15} │ {:>10} │ {:>8} │ {:>11} │",
            "Escenario / Protocolo", "Iter", "Throughput", "Promedio", "p95", "Transfer"
        );
        println!("├──────────────────────────────────┼──────────┼─────────────────┼────────────┼──────────┼─────────────┤");
        for r in &self.resultados {
            println!(
                "│ {:<32} │ {:>8} │ {:>10.2} op/s │ {:>7.2} µs │ {:>5} µs │ {:>8.2} MB/s │",
                r.nombre,
                r.iteraciones,
                r.throughput_ops_sec,
                r.latencia_promedio_us,
                r.latencia_p95_us,
                r.throughput_mb_sec
            );
        }
        println!("└──────────────────────────────────┴──────────┴─────────────────┴────────────┴──────────┴─────────────┘\n");
    }

    /// Genera la tabla en formato Markdown lista para exportar a `docs/experimentos/`.
    pub fn generar_markdown(&self) -> String {
        let mut md = String::new();
        md.push_str("| Escenario / Protocolo | Operaciones | Throughput | Latencia Promedio | Latencia p95 | Latencia p99 | Ancho de Banda |\n");
        md.push_str("| :--- | :--- | :--- | :--- | :--- | :--- | :--- |\n");
        for r in &self.resultados {
            md.push_str(&r.a_fila_markdown());
            md.push('\n');
        }
        md
    }

    /// Genera un documento CSV con encabezados y métricas numéricas puras sin formato visual.
    pub fn generar_csv(&self) -> String {
        let mut csv = String::new();
        csv.push_str("escenario,iteraciones,throughput_ops_sec,latencia_promedio_us,latencia_min_us,latencia_p50_us,latencia_p95_us,latencia_p99_us,latencia_max_us,bytes_totales,throughput_mb_sec\n");
        for r in &self.resultados {
            csv.push_str(&r.a_fila_csv());
            csv.push('\n');
        }
        csv
    }
}
