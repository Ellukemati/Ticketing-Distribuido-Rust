//! Pruebas baratas del script de la demo: que no se rompa por un error de sintaxis ni de opciones.
//!
//! No corre la demo completa (levanta procesos y ocupa puertos fijos): para eso, ver
//! `./scripts/demo.sh --auto`.

use std::fs;
use std::process::{Command, Output};
use std::sync::atomic::{AtomicU64, Ordering};
use tp_besteffort::red::ConfigRed;

const SCRIPT: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/scripts/demo.sh");
const CONFIGS: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/configs");

static CONTADOR_TEMP: AtomicU64 = AtomicU64::new(0);

/// Corre `demo.sh --topologia` con el archivo de configuración indicado (o el de por defecto).
fn topologia(config: Option<&str>) -> Output {
    let mut orden = Command::new("bash");
    orden.arg(SCRIPT);
    if let Some(config) = config {
        orden.args(["--config", config]);
    }
    orden
        .arg("--topologia")
        .output()
        .expect("ejecutar el script")
}

/// Escribe un archivo de configuración temporal y devuelve su ruta.
fn config_temporal(contenido: &str) -> String {
    let n = CONTADOR_TEMP.fetch_add(1, Ordering::Relaxed);
    let ruta =
        std::env::temp_dir().join(format!("tp_besteffort_demo_{}_{n}.ini", std::process::id()));
    fs::write(&ruta, contenido).expect("escribir la configuración");
    ruta.to_string_lossy().into_owned()
}

#[test]
fn el_script_tiene_sintaxis_valida() {
    let salida = Command::new("bash")
        .args(["-n", SCRIPT])
        .output()
        .expect("ejecutar bash");

    assert!(salida.status.success(), "{salida:?}");
}

#[test]
fn la_ayuda_describe_los_pasos_y_las_opciones() {
    let salida = Command::new("bash")
        .args([SCRIPT, "--ayuda"])
        .output()
        .expect("ejecutar el script");

    let texto = String::from_utf8_lossy(&salida.stdout);
    assert!(salida.status.success(), "{salida:?}");
    for esperado in [
        "Camino feliz",
        "misma entrada",
        "Se cae el líder",
        "--auto",
        "--sin-compilar",
        "--config",
        "--topologia",
        "--sin-peticiones",
        "--peticiones-todas",
        "--analytics-en-linea",
        "varias terminales",
    ] {
        assert!(texto.contains(esperado), "falta {esperado:?} en:\n{texto}");
    }
}

#[test]
fn una_opcion_desconocida_termina_con_codigo_dos() {
    let salida = Command::new("bash")
        .args([SCRIPT, "--no-existe"])
        .output()
        .expect("ejecutar el script");

    assert_eq!(salida.status.code(), Some(2));
    assert!(String::from_utf8_lossy(&salida.stderr).contains("--no-existe"));
}

#[test]
fn por_defecto_la_topologia_son_los_tres_nodos_del_config_ini() {
    let salida = topologia(None);

    let texto = String::from_utf8_lossy(&salida.stdout);
    assert!(salida.status.success(), "{salida:?}");
    assert!(texto.contains("Cluster de 3 nodo(s)"), "{texto}");
    assert!(
        texto.contains("nodo 3: clientes en 127.0.0.1:8084"),
        "{texto}"
    );
}

/// El script y el nodo leen el mismo archivo con parsers distintos (bash y Rust): tienen que
/// coincidir en cada nodo, o la demo levantaría un cluster distinto del que el nodo espera.
#[test]
fn el_script_y_el_nodo_leen_la_misma_topologia() {
    let mut archivos = vec![concat!(env!("CARGO_MANIFEST_DIR"), "/config.ini").to_owned()];
    for nombre in ["cluster_2_nodos.ini", "cluster_5_nodos.ini"] {
        archivos.push(format!("{CONFIGS}/{nombre}"));
    }

    for archivo in archivos {
        let nodos = ConfigRed::desde_archivo_para_nodo(&archivo, 1)
            .expect("el nodo lee la configuración")
            .nodos_cluster;
        let salida = topologia(Some(&archivo));
        let texto = String::from_utf8_lossy(&salida.stdout);

        assert!(salida.status.success(), "{archivo}: {salida:?}");
        assert!(
            texto.contains(&format!("Cluster de {} nodo(s)", nodos.len())),
            "{archivo}: {texto}"
        );
        for nodo in &nodos {
            let esperada = format!(
                "nodo {}: clientes en {}, control en {}",
                nodo.id,
                nodo.direccion_clientes(),
                nodo.direccion_cluster()
            );
            assert!(
                texto.contains(&esperada),
                "{archivo}: falta {esperada:?} en:\n{texto}"
            );
        }
    }
}

#[test]
fn los_ejemplos_tienen_la_cantidad_de_nodos_que_dicen() {
    for (nombre, cantidad) in [("cluster_2_nodos.ini", 2), ("cluster_5_nodos.ini", 5)] {
        let archivo = format!("{CONFIGS}/{nombre}");
        let nodos = ConfigRed::desde_archivo_para_nodo(&archivo, 1)
            .expect("el nodo lee la configuración")
            .nodos_cluster;

        assert_eq!(nodos.len(), cantidad, "{nombre}");
    }
}

#[test]
fn el_lider_inicial_es_el_nodo_de_mayor_id() {
    let salida = topologia(Some(&format!("{CONFIGS}/cluster_5_nodos.ini")));

    let texto = String::from_utf8_lossy(&salida.stdout);
    assert!(texto.contains("(nodo 5) es el líder inicial"), "{texto}");
}

#[test]
fn rechaza_configuraciones_invalidas_con_un_mensaje_claro() {
    let sin_nodos = config_temporal("[nodo_backend]\nttl_reserva_segundos = 120\n");
    let sin_seccion = config_temporal("[cluster]\nnodos = 1, 2\n[nodo_1]\nhost = 127.0.0.1\npuerto_clientes = 9000\npuerto_cluster = 9001\n");
    let host_remoto = config_temporal("[cluster]\nnodos = 1\n[nodo_1]\nhost = 10.0.0.5\npuerto_clientes = 9000\npuerto_cluster = 9001\n");
    let id_invalido = config_temporal("[cluster]\nnodos = uno\n");

    for (archivo, esperado) in [
        (sin_nodos.as_str(), "no define nodos"),
        (sin_seccion.as_str(), "[nodo_2]"),
        (host_remoto.as_str(), "esta máquina"),
        (id_invalido.as_str(), "inválido"),
        ("/no/existe.ini", "No existe"),
    ] {
        let salida = topologia(Some(archivo));

        assert_eq!(salida.status.code(), Some(2), "{archivo}: {salida:?}");
        let error = String::from_utf8_lossy(&salida.stderr);
        assert!(
            error.contains(esperado),
            "{archivo}: falta {esperado:?} en {error:?}"
        );
    }
    for archivo in [sin_nodos, sin_seccion, host_remoto, id_invalido] {
        let _ = fs::remove_file(archivo);
    }
}

#[test]
fn config_sin_archivo_es_un_error() {
    let salida = Command::new("bash")
        .args([SCRIPT, "--config"])
        .output()
        .expect("ejecutar el script");

    assert_eq!(salida.status.code(), Some(2));
}
