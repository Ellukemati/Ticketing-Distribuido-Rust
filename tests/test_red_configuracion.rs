//! Pruebas de lectura INI y argumentos CLI de la configuración de red.

use std::fs;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};
use tp_besteffort::red::ConfigRed;

static SIGUIENTE_ARCHIVO_TEMPORAL: AtomicUsize = AtomicUsize::new(0);

fn crear_configuracion(contenido: &str) -> String {
    let nanosegundos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("Reloj del sistema válido")
        .as_nanos();
    let secuencia = SIGUIENTE_ARCHIVO_TEMPORAL.fetch_add(1, Ordering::Relaxed);
    let ruta = std::env::temp_dir().join(format!(
        "tp_besteffort_config_red_{}_{}_{}.ini",
        std::process::id(),
        nanosegundos,
        secuencia
    ));
    fs::write(&ruta, contenido).expect("Escribir archivo INI temporal");
    ruta.to_string_lossy().into_owned()
}

#[test]
fn test_config_red_lee_seccion_nodo_backend() {
    let ruta = crear_configuracion(
        r#"
[nodo_backend]
puerto_clientes = 8100
ttl_reserva_segundos = 45
"#,
    );

    let config = ConfigRed::desde_archivo_para_nodo(&ruta, 1).expect("Leer configuración");
    fs::remove_file(&ruta).expect("Borrar archivo INI temporal");

    assert_eq!(config.puerto_clientes, 8100);
    assert_eq!(config.ttl_reserva_segundos, 45);
}

#[test]
fn test_cli_tiene_prioridad_sobre_archivo_ini() {
    let ruta = crear_configuracion(
        r#"
[nodo_backend]
puerto_clientes = 8100
ttl_reserva_segundos = 45
"#,
    );
    let argumentos = vec![
        String::from("nodo_backend"),
        String::from("--config"),
        ruta.clone(),
        String::from("--puerto"),
        String::from("8200"),
        String::from("--ttl-reserva-segundos"),
        String::from("90"),
    ];

    let config = ConfigRed::desde_argumentos(&argumentos).expect("Leer configuración");
    fs::remove_file(&ruta).expect("Borrar archivo INI temporal");

    assert_eq!(config.puerto_clientes, 8200);
    assert_eq!(config.ttl_reserva_segundos, 90);
}

#[test]
fn test_config_red_completa_valores_ausentes_con_defaults() {
    let ruta = crear_configuracion(
        r#"
[nodo_backend]
puerto_clientes = 8123
"#,
    );

    let config = ConfigRed::desde_archivo_para_nodo(&ruta, 1).expect("Leer configuración");
    fs::remove_file(&ruta).expect("Borrar archivo INI temporal");
    let defaults = ConfigRed::default();

    assert_eq!(config.puerto_clientes, 8123);
    assert_eq!(config.ttl_reserva_segundos, defaults.ttl_reserva_segundos);
}

#[test]
fn test_config_red_rechaza_valores_invalidos() {
    let ruta = crear_configuracion(
        r#"
[nodo_backend]
ttl_reserva_segundos = muchos
"#,
    );
    let error_ini = ConfigRed::desde_archivo_para_nodo(&ruta, 1).expect_err("TTL inválido");
    fs::remove_file(&ruta).expect("Borrar archivo INI temporal");

    let argumentos = vec![
        String::from("nodo_backend"),
        String::from("--config"),
        String::from("config.ini"),
        String::from("--modo"),
        String::from("async"),
    ];
    let error_cli = ConfigRed::desde_argumentos(&argumentos).expect_err("Argumento eliminado");

    assert!(error_ini.contains("ttl_reserva_segundos inválido"));
    assert!(error_cli.contains("Argumento desconocido: --modo"));
}

#[test]
fn test_config_red_selecciona_puertos_del_nodo_indicado_por_id() {
    let ruta = crear_configuracion(
        r#"
[nodo_backend]
ttl_reserva_segundos = 60

[cluster]
nodos = 1, 2

[nodo_1]
host = 127.0.0.1
puerto_clientes = 8080
puerto_cluster = 8081

[nodo_2]
host = 127.0.0.1
puerto_clientes = 8082
puerto_cluster = 8083
"#,
    );
    let argumentos = vec![
        String::from("nodo_backend"),
        String::from("--config"),
        ruta.clone(),
        String::from("--id"),
        String::from("2"),
    ];

    let config = ConfigRed::desde_argumentos(&argumentos).expect("Leer configuración");
    fs::remove_file(&ruta).expect("Borrar archivo INI temporal");

    assert_eq!(config.id_nodo, 2);
    assert_eq!(config.puerto_clientes, 8082);
    assert_eq!(config.nodos_cluster.len(), 2);
    assert_eq!(config.nodos_cluster[1].puerto_cluster, 8083);
}

#[test]
fn test_config_red_usa_wal_en_data_por_defecto() {
    let config = ConfigRed::default();

    assert!(config.usar_wal);
    assert_eq!(config.dir_datos, "data");
}

#[test]
fn test_config_red_wal_se_configura_por_ini_y_cli() {
    let ruta = crear_configuracion(
        r#"
[nodo_backend]
dir_datos = /var/tmp/datos_ini
"#,
    );
    let args = |extra: &[&str]| -> Vec<String> {
        ["nodo_backend", "--config", ruta.as_str()]
            .into_iter()
            .chain(extra.iter().copied())
            .map(String::from)
            .collect()
    };

    let del_ini = ConfigRed::desde_argumentos(&args(&[])).expect("Leer configuración");
    let por_cli = ConfigRed::desde_argumentos(&args(&["--dir-datos", "/var/tmp/datos_cli"]))
        .expect("Leer configuración");
    let sin_wal = ConfigRed::desde_argumentos(&args(&["--sin-wal"])).expect("Leer configuración");
    fs::remove_file(&ruta).expect("Borrar archivo INI temporal");

    assert_eq!(del_ini.dir_datos, "/var/tmp/datos_ini");
    assert!(del_ini.usar_wal);
    assert_eq!(por_cli.dir_datos, "/var/tmp/datos_cli");
    assert!(!sin_wal.usar_wal);
}

#[test]
fn test_config_red_registra_el_batch_salvo_que_se_pida_lo_contrario() {
    let args = |extra: &[&str]| -> Vec<String> {
        ["nodo_backend", "--config", "config.ini"]
            .into_iter()
            .chain(extra.iter().copied())
            .map(String::from)
            .collect()
    };

    let normal = ConfigRed::desde_argumentos(&args(&[])).expect("Leer configuración");
    let sin_batch =
        ConfigRed::desde_argumentos(&args(&["--sin-batch"])).expect("Leer configuración");

    assert!(normal.registrar_batch);
    assert!(!sin_batch.registrar_batch);
}

#[test]
fn test_config_red_lee_varios_eventos_de_la_cartelera() {
    let ruta = crear_configuracion(
        r#"
[nodo_backend]
ttl_reserva_segundos = 60

[cartelera]
eventos = 1, 2

[evento_1]
nombre = Final
filas = 10
asientos_por_fila = 20

[evento_2]
nombre = Recital
filas = 8
asientos_por_fila = 15
"#,
    );

    let config = ConfigRed::desde_archivo_para_nodo(&ruta, 1).expect("Leer configuración");
    fs::remove_file(&ruta).expect("Borrar archivo INI temporal");

    assert_eq!(config.eventos.len(), 2);
    assert_eq!(config.eventos[0].id(), 1);
    assert_eq!(config.eventos[0].nombre(), "Final");
    assert_eq!(config.eventos[1].id(), 2);
    assert_eq!(config.eventos[1].nombre(), "Recital");
}

#[test]
fn test_config_red_sin_cartelera_usa_el_evento_default() {
    let ruta = crear_configuracion(
        r#"
[nodo_backend]
puerto_clientes = 8123
"#,
    );

    let config = ConfigRed::desde_archivo_para_nodo(&ruta, 1).expect("Leer configuración");
    fs::remove_file(&ruta).expect("Borrar archivo INI temporal");
    let defaults = ConfigRed::default();

    assert_eq!(config.eventos.len(), 1);
    assert_eq!(config.eventos[0].id(), defaults.eventos[0].id());
    assert_eq!(config.eventos[0].nombre(), defaults.eventos[0].nombre());
}

#[test]
fn test_config_red_rechaza_evento_sin_seccion_o_dimension_invalida() {
    let sin_seccion = crear_configuracion(
        r#"
[nodo_backend]
ttl_reserva_segundos = 60

[cartelera]
eventos = 1, 9

[evento_1]
nombre = Final
filas = 10
asientos_por_fila = 20
"#,
    );
    let error_seccion =
        ConfigRed::desde_archivo_para_nodo(&sin_seccion, 1).expect_err("Falta [evento_9]");
    fs::remove_file(&sin_seccion).expect("Borrar archivo INI temporal");

    let dimension_invalida = crear_configuracion(
        r#"
[nodo_backend]
ttl_reserva_segundos = 60

[cartelera]
eventos = 1

[evento_1]
nombre = Final
filas = 0
asientos_por_fila = 20
"#,
    );
    let error_dimension =
        ConfigRed::desde_archivo_para_nodo(&dimension_invalida, 1).expect_err("filas = 0");
    fs::remove_file(&dimension_invalida).expect("Borrar archivo INI temporal");

    assert!(error_seccion.contains("Falta la sección [evento_9]"));
    assert!(error_dimension.contains("Evento inválido en [evento_1]"));
}

#[test]
fn test_config_red_cache_analytics_se_configura_por_ini_y_cli() {
    let ruta = crear_configuracion(
        r#"
[nodo_backend]
cache_analytics_ms = 400
"#,
    );
    let args = |extra: &[&str]| -> Vec<String> {
        ["nodo_backend", "--config", ruta.as_str()]
            .into_iter()
            .chain(extra.iter().copied())
            .map(String::from)
            .collect()
    };

    let del_ini = ConfigRed::desde_argumentos(&args(&[])).expect("Leer configuración");
    let por_cli = ConfigRed::desde_argumentos(&args(&["--cache-analytics-ms", "0"]))
        .expect("Leer configuración");
    let invalido = ConfigRed::desde_argumentos(&args(&["--cache-analytics-ms", "abc"]))
        .expect_err("Valor inválido");
    fs::remove_file(&ruta).expect("Borrar archivo INI temporal");

    assert_eq!(del_ini.cache_analytics_ms, 400);
    assert_eq!(por_cli.cache_analytics_ms, 0);
    assert!(invalido.contains("Valor inválido para --cache-analytics-ms"));
}
