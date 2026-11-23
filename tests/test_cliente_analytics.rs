//! Pruebas del cliente de consola de analytics contra servidores TCP reales.

use std::io::{BufRead, BufReader, Write};
use std::net::{SocketAddr, TcpListener};
use std::process::Command;
use std::sync::{Arc, RwLock};
use std::thread;
use std::time::Duration;
use tp_besteffort::cluster::nodo_par::NodoPar;
use tp_besteffort::cluster::EstadoCluster;
use tp_besteffort::concurrencia::MotorMutex;
use tp_besteffort::dominio::{Evento, MotorReserva};
use tp_besteffort::protocolo::{
    AnalyticsResponseJson, ComprasAnalyticsJson, EventoAnalyticsJson, IngresoRequestJson,
    ReservarRequestJson, RespuestaServidor, SolicitudCliente,
};
use tp_besteffort::red::{ClienteAnalytics, ServidorTcpPool, SesionCliente};

const TIMEOUT: Duration = Duration::from_secs(2);

fn motor() -> Arc<dyn MotorReserva> {
    let evento = Evento::nuevo(1, "Final", 2, 5).expect("grilla válida");
    Arc::new(MotorMutex::nuevo(vec![evento]))
}

/// Levanta un servidor con la sesión dada y devuelve su dirección.
fn servir(sesion: SesionCliente) -> SocketAddr {
    let servidor =
        ServidorTcpPool::nuevo("127.0.0.1:0", 2, Arc::new(sesion)).expect("crear el servidor");
    let direccion = servidor.direccion_local().expect("dirección local");
    thread::spawn(move || {
        let _ = servidor.servir();
    });
    direccion
}

/// Dirección en la que no escucha nadie.
fn direccion_cerrada() -> SocketAddr {
    let oyente = TcpListener::bind("127.0.0.1:0").expect("puerto libre");
    oyente.local_addr().expect("dirección local")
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
    let servidor = ServidorTcpPool::nuevo("127.0.0.1:0", 2, Arc::clone(&sesion)).expect("servidor");
    let direccion = servidor.direccion_local().expect("dirección local");
    thread::spawn(move || {
        let _ = servidor.servir();
    });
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
    let nodos = [
        NodoPar::nuevo(1, "127.0.0.1", 1, 0),
        NodoPar::nuevo(3, "127.0.0.1", lider.port(), 0),
    ];
    let estado = EstadoCluster::nuevo_estatico(1, &nodos).expect("cluster");
    let replica = servir(SesionCliente::con_cluster(
        motor(),
        Arc::new(RwLock::new(estado)),
    ));
    let mut cliente = ClienteAnalytics::nuevo(replica.to_string(), TIMEOUT);

    let analytics = cliente.consultar().expect("consulta con redirección");

    assert_eq!(analytics.eventos.len(), 1);
    assert_eq!(cliente.direccion(), lider.to_string());
}

#[test]
fn un_nodo_caido_da_un_error_claro() {
    let mut cliente = ClienteAnalytics::nuevo(direccion_cerrada().to_string(), TIMEOUT);

    let error = cliente.consultar().expect_err("no hay nodo");

    assert!(error.contains("No se pudo conectar"), "{error}");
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
            let respuesta = RespuestaServidor::no_soy_lider(3, direccion.to_string());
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
