//! Pruebas del cliente de consola de analytics contra servidores TCP reales.

mod falsos;

use falsos::servidor_async::{direccion_cerrada, estado_de_replica, servir, servir_compartida};
use std::io::{BufRead, BufReader, Write};
use std::net::TcpListener;
use std::process::Command;
use std::sync::Arc;
use std::thread;
use std::time::Duration;
use tp_besteffort::concurrencia::MotorMutex;
use tp_besteffort::dominio::{Evento, MotorReserva};
use tp_besteffort::protocolo::{
    AnalyticsResponseJson, ComprasAnalyticsJson, EventoAnalyticsJson, IngresoRequestJson,
    ReservarRequestJson, RespuestaServidor, SolicitudCliente,
};
use tp_besteffort::red::{ClienteAnalytics, SesionCliente};

const TIMEOUT: Duration = Duration::from_secs(2);

fn motor() -> Arc<dyn MotorReserva> {
    let evento = Evento::nuevo(1, "Final", 2, 5).expect("grilla válida");
    Arc::new(MotorMutex::nuevo(vec![evento]))
}

fn analytics_de_ejemplo() -> AnalyticsResponseJson {
    AnalyticsResponseJson::nuevo(
        vec![EventoAnalyticsJson {
            evento_id: 1,
            nombre: String::from("Final"),
            asientos_totales: 200,
            asientos_libres: 195,
            asientos_reservados: 0,
            entradas_vendidas: 5,
            ingresados: 2,
            pendientes_de_ingreso: 3,
            recaudacion: 5000,
        }],
        ComprasAnalyticsJson {
            cobros_aprobados: 2,
            cobros_rechazados: 1,
            cobros_inciertos: 0,
            ventas_confirmadas: 2,
            entradas_vendidas: 5,
            recaudacion: 5000,
        },
    )
}

#[test]
fn consulta_las_metricas_actuales_del_nodo() {
    let sesion = SesionCliente::nuevo(motor());
    let compra = ReservarRequestJson::nuevo(1, vec![1, 2], 5);
    sesion.procesar_solicitud(SolicitudCliente::ReservarAsientos(compra));
    let ingreso = IngresoRequestJson::nuevo(1, String::from("EV1-S1-P1"), 1);
    sesion.procesar_solicitud(SolicitudCliente::ValidarIngreso(ingreso));
    let direccion = servir(sesion);
    let mut cliente = ClienteAnalytics::nuevo(direccion.to_string(), TIMEOUT);

    let analytics = cliente.consultar().expect("consulta");

    let evento = &analytics.eventos[0];
    assert_eq!((evento.entradas_vendidas, evento.ingresados), (2, 1));
    assert_eq!(evento.pendientes_de_ingreso, 1);
    assert_eq!(analytics.compras.ventas_confirmadas, 1);
}

#[test]
fn cada_consulta_ve_lo_que_paso_desde_la_anterior() {
    let sesion = Arc::new(SesionCliente::nuevo(motor()));
    let direccion = servir_compartida(Arc::clone(&sesion));
    let mut cliente = ClienteAnalytics::nuevo(direccion.to_string(), TIMEOUT);

    let antes = cliente.consultar().expect("primera consulta");
    let compra = ReservarRequestJson::nuevo(1, vec![3], 5);
    sesion.procesar_solicitud(SolicitudCliente::ReservarAsientos(compra));
    let despues = cliente.consultar().expect("segunda consulta");

    assert_eq!(antes.eventos[0].entradas_vendidas, 0);
    assert_eq!(despues.eventos[0].entradas_vendidas, 1);
}

#[test]
fn una_replica_redirige_y_el_cliente_se_queda_con_la_direccion_del_lider() {
    let lider = servir(SesionCliente::nuevo(motor()));
    let estado = estado_de_replica(Some(lider.port()));
    let replica = servir(SesionCliente::nuevo(motor()).con_cluster(estado));
    let mut cliente = ClienteAnalytics::nuevo(replica.to_string(), TIMEOUT);

    let analytics = cliente.consultar().expect("consulta con redirección");

    assert_eq!(analytics.eventos.len(), 1);
    assert_eq!(cliente.direccion(), lider.to_string());
}

#[test]
fn una_replica_sin_lider_conocido_da_un_error_claro_y_no_cambia_de_direccion() {
    let replica = servir(SesionCliente::nuevo(motor()).con_cluster(estado_de_replica(None)));
    let mut cliente = ClienteAnalytics::nuevo(replica.to_string(), TIMEOUT);

    let error = cliente.consultar().expect_err("todavía no hay líder");

    assert!(error.contains("todavía no conoce al líder"), "{error}");
    assert_eq!(cliente.direccion(), replica.to_string());
}

#[test]
fn un_nodo_caido_da_un_error_claro() {
    let mut cliente = ClienteAnalytics::nuevo(direccion_cerrada().to_string(), TIMEOUT);

    let error = cliente.consultar().expect_err("no hay nodo");

    assert!(
        error.contains("No se pudo conectar") || error.contains("No se recibió respuesta"),
        "{error}"
    );
}

#[test]
fn un_nodo_que_no_responde_vence_por_timeout() {
    let oyente = TcpListener::bind("127.0.0.1:0").expect("puerto libre");
    let direccion = oyente.local_addr().expect("dirección local");
    thread::spawn(move || {
        // Acepta la conexión y no contesta nunca.
        let _conexion = oyente.accept();
        thread::sleep(Duration::from_secs(5));
    });
    let mut cliente = ClienteAnalytics::nuevo(direccion.to_string(), Duration::from_millis(200));

    let error = cliente.consultar().expect_err("el nodo no contesta");

    assert!(error.contains("No se recibió respuesta"), "{error}");
}

#[test]
fn una_redireccion_en_bucle_se_corta() {
    let oyente = TcpListener::bind("127.0.0.1:0").expect("puerto libre");
    let direccion = oyente.local_addr().expect("dirección local");
    thread::spawn(move || {
        // Siempre responde que el líder es él mismo.
        for conexion in oyente.incoming().flatten() {
            let mut escritor = conexion.try_clone().expect("clonar");
            let mut linea = String::new();
            let _ = BufReader::new(conexion).read_line(&mut linea);
            let respuesta = RespuestaServidor::no_soy_lider(Some(3), Some(direccion.to_string()));
            let json = serde_json::to_string(&respuesta).expect("serializar");
            let _ = writeln!(escritor, "{json}");
        }
    });
    let mut cliente = ClienteAnalytics::nuevo(direccion.to_string(), TIMEOUT);

    let error = cliente.consultar().expect_err("bucle de redirecciones");

    assert!(error.contains("Demasiadas redirecciones"), "{error}");
}

#[test]
fn formatea_las_metricas_para_la_consola() {
    let texto = ClienteAnalytics::formatear(&analytics_de_ejemplo());

    assert_eq!(
        texto,
        "Evento #1 - Final\n\
         \x20 Asientos:    200 en total | 195 libres | 0 reservados | 5 vendidos\n\
         \x20 Ingreso:     2 ingresados | 3 pendientes de ingreso\n\
         \x20 Recaudación: $5000\n\
         Compras de este nodo (desde que arrancó):\n\
         \x20 Cobros: 2 aprobados | 1 rechazados | 0 inciertos\n\
         \x20 Ventas: 2 confirmadas | 5 entradas | $5000\n"
    );
}

#[test]
fn el_binario_muestra_las_metricas_y_termina_con_una_sola_consulta() {
    let direccion = servir(SesionCliente::nuevo(motor()));

    let salida = Command::new(env!("CARGO_BIN_EXE_cliente_analytics"))
        .args(["--direccion", &direccion.to_string(), "--una-vez"])
        .output()
        .expect("ejecutar el binario");

    let texto = String::from_utf8_lossy(&salida.stdout);
    assert!(salida.status.success(), "{salida:?}");
    assert!(texto.contains("Evento #1 - Final"), "{texto}");
    assert!(texto.contains("Compras de este nodo"), "{texto}");
}

#[test]
fn el_binario_falla_con_codigo_distinto_de_cero_si_no_hay_nodo() {
    let salida = Command::new(env!("CARGO_BIN_EXE_cliente_analytics"))
        .args(["--direccion", &direccion_cerrada().to_string(), "--una-vez"])
        .output()
        .expect("ejecutar el binario");

    assert_eq!(salida.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&salida.stderr).contains("No se pudo conectar"));
}

#[test]
fn el_binario_rechaza_argumentos_invalidos() {
    let salida = Command::new(env!("CARGO_BIN_EXE_cliente_analytics"))
        .args(["--intervalo-ms", "0"])
        .output()
        .expect("ejecutar el binario");

    assert_eq!(salida.status.code(), Some(2));
}

/// Un líder de juguete que atiende una sola consulta y desaparece, como un líder que cae.
///
/// Cierra su puerto apenas acepta la conexión, así las siguientes son rechazadas de inmediato.
fn lider_que_responde_una_vez() -> std::net::SocketAddr {
    let oyente = TcpListener::bind("127.0.0.1:0").expect("puerto libre");
    let direccion = oyente.local_addr().expect("dirección local");
    thread::spawn(move || {
        if let Ok((conexion, _)) = oyente.accept() {
            drop(oyente);
            let mut escritor = conexion.try_clone().expect("clonar");
            let mut linea = String::new();
            let _ = BufReader::new(conexion).read_line(&mut linea);
            let respuesta = RespuestaServidor::Analytics(analytics_de_ejemplo());
            let json = serde_json::to_string(&respuesta).expect("serializar");
            let _ = writeln!(escritor, "{json}");
        }
    });
    direccion
}

#[test]
fn si_el_lider_memorizado_cae_prueba_con_los_demas_nodos_y_sigue_al_nuevo_lider() {
    let lider_viejo = lider_que_responde_una_vez();
    let lider_nuevo = servir(SesionCliente::nuevo(motor()));
    let replica = servir(
        SesionCliente::nuevo(motor()).con_cluster(estado_de_replica(Some(lider_nuevo.port()))),
    );
    let mut cliente = ClienteAnalytics::nuevo(lider_viejo.to_string(), TIMEOUT)
        .con_alternativas(vec![replica.to_string()]);

    assert!(cliente.consultar().is_ok());
    assert_eq!(cliente.direccion(), lider_viejo.to_string());
    // Ahora el líder viejo ya no está: antes la terminal insistía con él para siempre.
    let analytics = cliente.consultar().expect("tiene que pasar al nuevo líder");

    assert_eq!(analytics.eventos.len(), 1);
    assert_eq!(cliente.direccion(), lider_nuevo.to_string());
}

#[test]
fn sin_alternativas_un_lider_caido_deja_al_cliente_sin_respuesta() {
    let lider_viejo = lider_que_responde_una_vez();
    let mut cliente = ClienteAnalytics::nuevo(lider_viejo.to_string(), TIMEOUT);
    assert!(cliente.consultar().is_ok());

    let error = cliente
        .consultar()
        .expect_err("no hay a quién más preguntar");

    assert!(
        error.contains("No se pudo conectar") || error.contains("No se recibió respuesta"),
        "{error}"
    );
}

#[test]
fn durante_una_eleccion_el_error_explica_que_todavia_no_hay_lider() {
    // Un nodo caído y otro vivo que todavía no conoce al líder: lo informativo es lo segundo.
    let sin_lider = servir(SesionCliente::nuevo(motor()).con_cluster(estado_de_replica(None)));
    let mut cliente = ClienteAnalytics::nuevo(direccion_cerrada().to_string(), TIMEOUT)
        .con_alternativas(vec![sin_lider.to_string()]);

    let error = cliente.consultar().expect_err("no hay líder");

    assert!(error.contains("elección en curso"), "{error}");
}

#[test]
fn las_alternativas_repetidas_no_se_consultan_dos_veces() {
    let direccion = servir(SesionCliente::nuevo(motor()));
    let mut cliente = ClienteAnalytics::nuevo(direccion.to_string(), TIMEOUT)
        .con_alternativas(vec![direccion.to_string(), direccion.to_string()]);

    assert!(cliente.consultar().is_ok());
}

/// Escribe un archivo de configuración con dos nodos y devuelve su ruta.
fn config_con_dos_nodos(puerto_nodo_1: u16, puerto_nodo_2: u16) -> std::path::PathBuf {
    let ruta = std::env::temp_dir().join(format!(
        "tp_besteffort_analytics_{}_{puerto_nodo_1}_{puerto_nodo_2}.ini",
        std::process::id()
    ));
    let texto = format!(
        "[nodo_backend]\nttl_reserva_segundos = 120\n\n[cluster]\nnodos = 1, 2\n\n\
         [nodo_1]\nhost = 127.0.0.1\npuerto_clientes = {puerto_nodo_1}\npuerto_cluster = 1\n\n\
         [nodo_2]\nhost = 127.0.0.1\npuerto_clientes = {puerto_nodo_2}\npuerto_cluster = 1\n"
    );
    std::fs::write(&ruta, texto).expect("escribir la configuración");
    ruta
}

#[test]
fn el_binario_con_varias_direcciones_prueba_la_siguiente_si_la_primera_cae() {
    let viva = servir(SesionCliente::nuevo(motor()));
    let direcciones = format!("{},{viva}", direccion_cerrada());

    let salida = Command::new(env!("CARGO_BIN_EXE_cliente_analytics"))
        .args(["--direccion", &direcciones, "--una-vez"])
        .output()
        .expect("ejecutar el binario");

    assert!(salida.status.success(), "{salida:?}");
    assert!(String::from_utf8_lossy(&salida.stdout).contains(&format!("nodo {viva}")));
}

#[test]
fn el_binario_lee_los_nodos_del_archivo_de_configuracion_y_prueba_con_todos() {
    let viva = servir(SesionCliente::nuevo(motor()));
    // El nodo de mayor id (el 2) está caído; el 1, vivo, atiende.
    let config = config_con_dos_nodos(viva.port(), direccion_cerrada().port());

    let salida = Command::new(env!("CARGO_BIN_EXE_cliente_analytics"))
        .arg("--config")
        .arg(&config)
        .arg("--una-vez")
        .output()
        .expect("ejecutar el binario");

    assert!(salida.status.success(), "{salida:?}");
    assert!(String::from_utf8_lossy(&salida.stdout).contains("Evento #1 - Final"));
    let _ = std::fs::remove_file(config);
}

#[test]
fn el_binario_rechaza_un_archivo_de_configuracion_inexistente() {
    let salida = Command::new(env!("CARGO_BIN_EXE_cliente_analytics"))
        .args(["--config", "/no/existe.ini", "--una-vez"])
        .output()
        .expect("ejecutar el binario");

    assert_eq!(salida.status.code(), Some(2));
    assert!(String::from_utf8_lossy(&salida.stderr).contains("No se pudo leer"));
}
