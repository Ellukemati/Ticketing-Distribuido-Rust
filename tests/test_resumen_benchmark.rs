//! Pruebas del resumidor del benchmark: estadísticas y tablas de Markdown.
//!
//! Los CSV de prueba se arman con valores simples para poder verificar las cuentas a mano.

use std::collections::HashMap;
use tp_besteffort::benchmark::concurrencia::InformeCorrida;
use tp_besteffort::benchmark::resumen::{resumir_csv, ErrorResumen, Estadisticas};

/// Columnas del CSV que escribe el script: `rep`, las del binario y las de `/usr/bin/time`.
fn encabezado() -> Vec<String> {
    std::iter::once("rep")
        .chain(InformeCorrida::encabezado_csv().split(','))
        .chain(["rss_proceso_kb", "cpu_proceso_s"])
        .map(str::to_owned)
        .collect()
}

/// Una fila completa: lo que no se indica vale 0, salvo la combinación por omisión.
fn fila(valores: &[(&str, &str)]) -> String {
    let indicados: HashMap<&str, &str> = valores.iter().copied().collect();
    encabezado()
        .iter()
        .map(|columna| match columna.as_str() {
            "variante" => indicados.get("variante").copied().unwrap_or("mutex"),
            "escenario" => indicados.get("escenario").copied().unwrap_or("e1"),
            "hilos" => indicados.get("hilos").copied().unwrap_or("4"),
            "llamadas_objetivo" => indicados
                .get("llamadas_objetivo")
                .copied()
                .unwrap_or("1000"),
            otra => indicados.get(otra).copied().unwrap_or("0"),
        })
        .collect::<Vec<_>>()
        .join(",")
}

fn csv(filas: &[String]) -> String {
    format!("{}\n{}\n", encabezado().join(","), filas.join("\n"))
}

fn resumen(filas: &[String]) -> String {
    resumir_csv(&csv(filas)).expect("CSV válido")
}

// ---------------------------------------------------------------------------------------
// Estadísticas
// ---------------------------------------------------------------------------------------

#[test]
fn s1_las_estadisticas_se_calculan_a_mano() {
    let e = Estadisticas::desde(&[100.0, 200.0, 600.0]).expect("estadísticas");

    assert_eq!(e.n, 3);
    assert_eq!(e.media, 300.0);
    assert_eq!(e.mediana, 200.0);
    assert_eq!(e.minimo, 100.0);
    assert_eq!(e.maximo, 600.0);
    // Desviación muestral: raíz de (200² + 100² + 300²) / 2 = raíz de 70000.
    assert!((e.desviacion - 70_000f64.sqrt()).abs() < 1e-9);
}

#[test]
fn s2_la_mediana_de_una_cantidad_par_es_el_promedio_de_los_centrales() {
    let e = Estadisticas::desde(&[4.0, 1.0, 3.0, 2.0]).expect("estadísticas");

    assert_eq!(e.mediana, 2.5);
    assert_eq!(e.media, 2.5);
}

#[test]
fn s3_un_solo_valor_tiene_desviacion_cero_y_ninguno_no_tiene_estadisticas() {
    let e = Estadisticas::desde(&[7.0]).expect("estadísticas");

    assert_eq!((e.media, e.mediana, e.desviacion), (7.0, 7.0, 0.0));
    assert_eq!(Estadisticas::desde(&[]), None);
}

#[test]
fn s4_un_valor_atipico_mueve_la_media_pero_no_la_mediana() {
    let e = Estadisticas::desde(&[10.0, 11.0, 12.0, 10.0, 1000.0]).expect("estadísticas");

    assert_eq!(e.mediana, 11.0);
    assert!(e.media > 200.0);
}

// ---------------------------------------------------------------------------------------
// Tablas
// ---------------------------------------------------------------------------------------

#[test]
fn s5_la_tabla_de_rendimiento_resume_las_repeticiones() {
    let filas: Vec<String> = [100, 200, 600]
        .iter()
        .enumerate()
        .map(|(i, throughput)| {
            fila(&[
                ("rep", &(i + 1).to_string()),
                ("throughput_ops_s", &throughput.to_string()),
                ("lat_p50_ns", "2000"),
                ("lat_p99_ns", "10000"),
            ])
        })
        .collect();

    let md = resumen(&filas);

    assert!(md.contains("## E1: evento caliente, 1000 llamadas"), "{md}");
    assert!(
        md.contains("| mutex | 4 | 3 | 300 | 200 | 100 | 600 | 265 | 2.000 | 10.000 | 10.000 |"),
        "{md}"
    );
}

#[test]
fn s6_la_tabla_de_recursos_usa_la_ventana_y_calcula_los_nucleos_medios() {
    let filas: Vec<String> = [1000, 2000, 3000]
        .iter()
        .map(|cpu| {
            fila(&[
                ("duracion_s", "1.0"),
                ("cpu_ventana_ms", &cpu.to_string()),
                ("rss_pico_ventana_kb", "102400"),
                ("ctx_voluntarios_ventana", "50"),
                ("ctx_involuntarios_ventana", "4"),
                ("rss_proceso_kb", "204800"),
            ])
        })
        .collect();

    let md = resumen(&filas);

    assert!(
        md.contains("| mutex | 4 | 2000.0 | 2000.0 | 2.00 | 100.0 | 100.0 | 50 | 4 | 200.0 |"),
        "{md}"
    );
}

#[test]
fn s7_un_dato_que_no_se_pudo_medir_figura_como_nd() {
    let md = resumen(&[fila(&[("cpu_ventana_ms", ""), ("rss_pico_ventana_kb", "")])]);

    assert!(
        md.contains("| mutex | 4 | n/d | n/d | n/d | n/d | n/d |"),
        "{md}"
    );
}

#[test]
fn s8_hay_una_seccion_por_escenario_y_cantidad_de_llamadas() {
    let md = resumen(&[
        fila(&[("escenario", "e1"), ("llamadas_objetivo", "1000")]),
        fila(&[("escenario", "e1"), ("llamadas_objetivo", "100000")]),
        fila(&[("escenario", "e2"), ("llamadas_objetivo", "1000")]),
    ]);

    assert!(md.contains("## E1: evento caliente, 1000 llamadas"));
    assert!(md.contains("## E1: evento caliente, 100000 llamadas"));
    assert!(md.contains("## E2: eventos repartidos, 1000 llamadas"));
    assert_eq!(md.matches("### Rendimiento").count(), 3);
    assert_eq!(md.matches("### Recursos durante la ventana").count(), 3);
}

#[test]
fn s9_las_filas_se_ordenan_por_hilos_y_con_los_mismos_hilos_mutex_va_antes_que_mpsc() {
    let md = resumen(&[
        fila(&[("variante", "mpsc"), ("hilos", "16")]),
        fila(&[("variante", "desacoplado"), ("hilos", "4")]),
        fila(&[("variante", "mpsc"), ("hilos", "4")]),
        fila(&[("variante", "mutex"), ("hilos", "16")]),
        fila(&[("variante", "mutex"), ("hilos", "4")]),
        fila(&[("variante", "mutex"), ("hilos", "4")]),
        fila(&[("variante", "referencia"), ("hilos", "1")]),
    ]);
    let rendimiento = md.split("### Recursos").next().expect("sección");

    let posiciones: Vec<Option<usize>> = [
        "| referencia | 1 | 1 |",
        "| mutex | 4 | 2 |",
        "| mpsc | 4 | 1 |",
        "| desacoplado | 4 | 1 |",
        "| mutex | 16 | 1 |",
        "| mpsc | 16 | 1 |",
    ]
    .iter()
    .map(|fila| rendimiento.find(fila))
    .collect();
    assert!(posiciones.iter().all(Option::is_some), "{md}");
    let mut ordenadas = posiciones.clone();
    ordenadas.sort();
    assert_eq!(posiciones, ordenadas, "filas fuera de orden:\n{md}");
}

#[test]
fn s10_el_resumen_es_markdown_prolijo() {
    let md = resumen(&[fila(&[]), fila(&[("variante", "mpsc")])]);

    assert!(md.starts_with("# Resumen del benchmark de concurrencia\n\n"));
    assert!(md.ends_with("|\n"));
    assert!(!md.ends_with("\n\n"));
    assert!(md.lines().all(|linea| linea == linea.trim_end()));
    assert!(!md.contains("\n\n\n"));
    assert_eq!(md.matches("\n# ").count(), 0, "debe haber un solo título");
}

// ---------------------------------------------------------------------------------------
// Errores
// ---------------------------------------------------------------------------------------

fn detalle(resultado: Result<String, ErrorResumen>) -> String {
    match resultado {
        Err(ErrorResumen::Formato(detalle)) => detalle,
        otro => panic!("se esperaba un error de formato y se obtuvo {otro:?}"),
    }
}

#[test]
fn s11_un_archivo_vacio_o_sin_corridas_se_rechaza() {
    assert!(detalle(resumir_csv("")).contains("vacío"));

    let solo_encabezado = format!("{}\n", encabezado().join(","));
    assert!(detalle(resumir_csv(&solo_encabezado)).contains("no tiene corridas"));
}

#[test]
fn s12_una_fila_con_columnas_de_menos_se_rechaza_indicando_la_linea() {
    let mut texto = csv(&[fila(&[])]);
    texto.push_str("mutex,e1,4\n");

    assert!(detalle(resumir_csv(&texto)).contains("línea 3"));
}

#[test]
fn s13_un_valor_no_numerico_se_rechaza() {
    let texto = csv(&[fila(&[("throughput_ops_s", "rapido")])]);

    let mensaje = detalle(resumir_csv(&texto));

    assert!(
        mensaje.contains("throughput_ops_s no es un número"),
        "{mensaje}"
    );
}

#[test]
fn s14_hilos_o_llamadas_que_no_son_enteros_se_rechazan() {
    let texto = csv(&[fila(&[("hilos", "cuatro")])]);

    assert!(detalle(resumir_csv(&texto)).contains("hilos"));
}
