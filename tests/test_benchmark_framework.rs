//! Pruebas unitarias para el framework de benchmarking.

use std::time::Duration;
use tp_besteffort::benchmark::{
    ConfiguracionBenchmark, ReporteComparativo, ResultadoBenchmark, RunnerBenchmark,
};
use tp_besteffort::constantes::{
    BENCHMARK_CONCURRENCIA_MONOHILO, BENCHMARK_WARMUP_MAXIMO, BENCHMARK_WARMUP_MINIMO,
};

#[test]
fn test_configuracion_benchmark_estandar() {
    let conf = ConfiguracionBenchmark::estandar("Test Caso", 100);
    assert_eq!(conf.nombre_caso, "Test Caso");
    assert_eq!(conf.iteraciones, 100);
    assert_eq!(conf.concurrencia_hilos, BENCHMARK_CONCURRENCIA_MONOHILO);
    // 100 / 10 = 10 -> warmup dentro de los límites
    assert_eq!(conf.warmup_iteraciones, 10);

    // Verificación de clamp mínimo
    let conf_chica = ConfiguracionBenchmark::estandar("Chica", 5);
    assert_eq!(conf_chica.warmup_iteraciones, BENCHMARK_WARMUP_MINIMO);

    // Verificación de clamp máximo
    let conf_grande = ConfiguracionBenchmark::estandar("Grande", 1_000_000);
    assert_eq!(conf_grande.warmup_iteraciones, BENCHMARK_WARMUP_MAXIMO);
}

#[test]
fn test_resultado_benchmark_calculos() {
    let latencias = vec![
        Duration::from_micros(10),
        Duration::from_micros(20),
        Duration::from_micros(30),
        Duration::from_micros(40),
        Duration::from_micros(50),
    ];
    let tiempo_total = Duration::from_millis(1);
    let bytes_totales = 500;

    let res =
        ResultadoBenchmark::calcular("Prueba Latencias", latencias, tiempo_total, bytes_totales);

    assert_eq!(res.iteraciones, 5);
    assert_eq!(res.latencia_min_us, 10);
    assert_eq!(res.latencia_max_us, 50);
    assert_eq!(res.latencia_p50_us, 30);
    assert!(res.latencia_promedio_us >= 29.0 && res.latencia_promedio_us <= 31.0);
    assert!(res.throughput_ops_sec > 0.0);
    assert!(res.throughput_mb_sec > 0.0);

    let fila_md = res.a_fila_markdown();
    assert!(fila_md.contains("Prueba Latencias"));
    assert!(fila_md.contains("ops/s"));
}

#[test]
fn test_resultado_benchmark_vacio() {
    let res = ResultadoBenchmark::calcular("Vacio", Vec::new(), Duration::from_secs(1), 0);
    assert_eq!(res.iteraciones, 0);
    assert_eq!(res.throughput_ops_sec, 0.0);
    assert_eq!(res.latencia_promedio_us, 0.0);
}

#[test]
fn test_runner_benchmark_secuencial_y_concurrente() {
    let conf_seq = ConfiguracionBenchmark::nuevo("Secuencial", 50, 5, 1);
    let res_seq = RunnerBenchmark::ejecutar_secuencial(&conf_seq, || 1 + 1);
    assert_eq!(res_seq.iteraciones, 50);
    assert_eq!(res_seq.bytes_totales, 100);

    let hilos = 4;
    let conf_conc = ConfiguracionBenchmark::nuevo("Concurrente", 100, 10, hilos);
    let res_conc = RunnerBenchmark::ejecutar_concurrente(&conf_conc, || 2 * 2);
    assert_eq!(res_conc.iteraciones, 100);
    assert_eq!(res_conc.bytes_totales, 400);
}

#[test]
fn test_reporte_comparativo() {
    let mut reporte = ReporteComparativo::nuevo();
    let res1 = ResultadoBenchmark::calcular(
        "Escenario A",
        vec![Duration::from_micros(15)],
        Duration::from_millis(1),
        100,
    );
    let res2 = ResultadoBenchmark::calcular(
        "Escenario B",
        vec![Duration::from_micros(25)],
        Duration::from_millis(1),
        200,
    );

    reporte.agregar(res1);
    reporte.agregar(res2);

    let md = reporte.generar_markdown();
    assert!(md.contains("Escenario A"));
    assert!(md.contains("Escenario B"));
    assert!(md.contains("| Escenario / Protocolo |"));

    let csv = reporte.generar_csv();
    assert!(csv.starts_with("escenario,iteraciones,throughput_ops_sec"));
    assert!(csv.contains("Escenario A,1,"));
    assert!(csv.contains("Escenario B,1,"));

    // Verifica que imprimir_consola no falle
    reporte.imprimir_consola();
}
