//! Motor de ejecución para benchmarks estandarizados.

use crate::benchmark::configuracion_benchmark::ConfiguracionBenchmark;
use crate::benchmark::resultado_benchmark::ResultadoBenchmark;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Barrier};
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
    ///
    /// Usa una [`Barrier`] para iniciar el cronómetro una vez que todos los hilos están creados
    /// (evitando medir overhead de `thread::spawn`) y reparte el resto de iteraciones para ejecutar
    /// exactamente `config.iteraciones`.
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

        let hilos = config.concurrencia_hilos.max(1);
        let base = config.iteraciones / hilos;
        let resto = config.iteraciones % hilos;

        let op = Arc::new(operacion);
        let bytes_acumulados = Arc::new(AtomicUsize::new(0));
        let barrera_inicio = Arc::new(Barrier::new(hilos + 1));
        let mut handlers = Vec::with_capacity(hilos);

        for indice in 0..hilos {
            let op_clone = Arc::clone(&op);
            let bytes_clone = Arc::clone(&bytes_acumulados);
            let barrera_clone = Arc::clone(&barrera_inicio);
            let iter_hilo = base + usize::from(indice < resto);

            let handle = thread::spawn(move || {
                let mut latencias_locales = Vec::with_capacity(iter_hilo);
                let mut bytes_locales = 0;

                barrera_clone.wait();
                for _ in 0..iter_hilo {
                    let inicio = Instant::now();
                    bytes_locales += op_clone();
                    latencias_locales.push(inicio.elapsed());
                }

                bytes_clone.fetch_add(bytes_locales, Ordering::Relaxed);
                latencias_locales
            });

            handlers.push(handle);
        }

        barrera_inicio.wait();
        let inicio_total = Instant::now();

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
