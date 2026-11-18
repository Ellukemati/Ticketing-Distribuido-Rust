//! Un solo hilo de carga ocupa aproximadamente un núcleo durante la ventana medida.
//!
//! Es la comprobación más directa de que la medición de CPU es correcta: la referencia no
//! tiene locks ni canales, así que su único hilo está siempre ejecutando.
//!
//! Va en un archivo aparte, con un único test, porque la muestra de recursos mide todos los
//! hilos vivos del proceso y `cargo test` corre los tests de un mismo archivo en paralelo:
//! con otros tests trabajando a la vez, la CPU de ellos se sumaría a la que se quiere medir.
//! El binario real no tiene ese problema porque hace una sola corrida por proceso.

#[cfg(target_os = "linux")]
#[test]
fn n1_la_referencia_de_un_hilo_usa_un_nucleo() {
    use tp_besteffort::benchmark::concurrencia::{
        ejecutar_referencia, ConfiguracionCorrida, Escenario, Variante,
    };

    let config = ConfiguracionCorrida::nuevo(
        Variante::Referencia,
        Escenario::EventoCaliente,
        1,
        200_000,
        1,
    )
    .expect("configuración válida");

    let informe = ejecutar_referencia(&config).expect("corrida válida");

    let nucleos = informe.cpu_ventana_ms.expect("cpu medida") / (informe.duracion_s * 1000.0);
    assert!(
        (0.7..1.3).contains(&nucleos),
        "un hilo de carga midió {nucleos} núcleos"
    );
}
