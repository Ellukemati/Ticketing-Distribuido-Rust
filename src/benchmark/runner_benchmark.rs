//! Motor de ejecución para benchmarks estandarizados.

use crate::benchmark::configuracion_benchmark::ConfiguracionBenchmark;
use crate::benchmark::resultado_benchmark::ResultadoBenchmark;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::Instant;

/// Ejecutor versátil y modular de pruebas de rendimiento.
pub struct RunnerBenchmark;

impl RunnerBenchmark {
    /// Ejecuta una función secuencial repetidamente midiendo latencia por iteración y bytes totales.
    pub fn ejecutar_secuencial<F>(
        config: &ConfiguracionBenchmark,
        mut operacion: F,
    ) -> ResultadoBenchmark
    where
        F: FnMut() -> usize,
    {
        for _ in 0..config.warmup_iteraciones {
            let _ = operacion();
        }

        let mut latencias = Vec::with_capacity(config.iteraciones);
        let mut bytes_totales = 0;

        let inicio_total = Instant::now();
        for _ in 0..config.iteraciones {
            let inicio = Instant::now();
            let bytes = operacion();
            latencias.push(inicio.elapsed());
            bytes_totales += bytes;
        }
        let duracion_total = inicio_total.elapsed();

        ResultadoBenchmark::calcular(
            &config.nombre_caso,
            latencias,
            duracion_total,
            bytes_totales,
        )
    }

    /// Ejecuta una función distribuida concurrentemente entre `config.concurrencia_hilos` hilos del SO.
    pub fn ejecutar_concurrente<F>(
        config: &ConfiguracionBenchmark,
        operacion: F,
    ) -> ResultadoBenchmark
    where
        F: Fn() -> usize + Send + Sync + 'static,
    {
        for _ in 0..config.warmup_iteraciones {
            let _ = operacion();
        }

        let op = Arc::new(operacion);
        let iter_por_hilo = config.iteraciones / config.concurrencia_hilos;
        let bytes_acumulados = Arc::new(AtomicUsize::new(0));

        let inicio_total = Instant::now();
        let mut handlers = Vec::with_capacity(config.concurrencia_hilos);

        for _ in 0..config.concurrencia_hilos {
            let op_clone = Arc::clone(&op);
            let bytes_clone = Arc::clone(&bytes_acumulados);

            let handle = thread::spawn(move || {
                let mut latencias_locales = Vec::with_capacity(iter_por_hilo);
                let mut bytes_locales = 0;

                for _ in 0..iter_por_hilo {
                    let inicio = Instant::now();
                    bytes_locales += op_clone();
                    latencias_locales.push(inicio.elapsed());
                }

                bytes_clone.fetch_add(bytes_locales, Ordering::Relaxed);
                latencias_locales
            });

            handlers.push(handle);
        }

        let mut latencias_totales = Vec::with_capacity(config.iteraciones);
        for h in handlers {
            if let Ok(lats) = h.join() {
                latencias_totales.extend(lats);
            }
        }
        let duracion_total = inicio_total.elapsed();
        let bytes_totales = bytes_acumulados.load(Ordering::Relaxed);

        ResultadoBenchmark::calcular(
            &config.nombre_caso,
            latencias_totales,
            duracion_total,
            bytes_totales,
        )
    }
}
