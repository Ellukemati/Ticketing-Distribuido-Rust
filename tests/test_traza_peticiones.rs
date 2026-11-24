//! Pruebas esenciales de la traza de peticiones y de la consulta de estado del nodo.

mod falsos;

use falsos::servidor_async::{estado_de_lider, estado_de_replica};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Barrier, Mutex};
use std::thread;
use std::time::{Duration, Instant};
use tp_besteffort::concurrencia::MotorMutex;
use tp_besteffort::dominio::{Evento, MotorReserva};
use tp_besteffort::protocolo::{RespuestaServidor, SolicitudCliente};
use tp_besteffort::red::{SesionCliente, TrazaPeticiones};

const ESPERA: Duration = Duration::from_secs(5);

fn motor() -> Arc<dyn MotorReserva> {
    let evento = Evento::nuevo(1, "Final", 4, 5).expect("grilla válida");
    Arc::new(MotorMutex::nuevo(vec![evento]))
}

fn esperar_hasta(
    lineas: &Arc<Mutex<Vec<String>>>,
    condicion: impl Fn(&str) -> bool,
) -> Vec<String> {
    let limite = Instant::now() + ESPERA;
    loop {
        let actuales = lineas.lock().expect("lock").clone();
        if actuales.iter().any(|linea| condicion(linea)) || Instant::now() > limite {
            return actuales;
        }
        thread::sleep(Duration::from_millis(5));
    }
}

fn esperar_lineas(lineas: &Arc<Mutex<Vec<String>>>, cantidad: usize) -> Vec<String> {
    let limite = Instant::now() + ESPERA;
    loop {
        let actuales = lineas.lock().expect("lock").clone();
        if actuales.len() >= cantidad || Instant::now() > limite {
            return actuales;
        }
        thread::sleep(Duration::from_millis(5));
    }
}

fn sesion_con_traza() -> (SesionCliente, Arc<Mutex<Vec<String>>>) {
    let (traza, lineas) = TrazaPeticiones::en_memoria(1_000);
    (
        SesionCliente::nuevo(motor()).con_traza(Arc::new(traza)),
        lineas,
    )
}

#[test]
fn cada_peticion_deja_una_linea_y_omite_consultas_de_monitoreo() {
    let (sesion, lineas) = sesion_con_traza();

    sesion.procesar_linea(r#"{"tipo":"ConsultarEstado"}"#);
    sesion.procesar_linea(r#"{"tipo":"ConsultarAnalytics"}"#);
    sesion.procesar_linea(r#"{"tipo":"SugerirAsientos","evento_id":1,"cantidad":3}"#);
    sesion.procesar_linea(
        r#"{"tipo":"ReservarAsientos","evento_id":1,"asientos":[1,2,3],"cliente_id":7}"#,
    );
    sesion.procesar_linea(
        r#"{"tipo":"ValidarIngreso","evento_id":1,"ticket_id":"EV1-S1-P1","molinete_id":2}"#,
    );
    sesion.procesar_linea("esto no es json");

    let lineas = esperar_lineas(&lineas, 4);
    assert_eq!(lineas.len(), 4, "{lineas:#?}");
    assert!(lineas[0].contains("SugerirAsientos evento=1 cantidad=3 -> asientos [1, 2, 3]"));
    assert!(lineas[1].contains(
        "ReservarAsientos evento=1 asientos=[1, 2, 3] cliente=7 -> COMPRA OK TX-1-P1 (3 ticket(s))"
    ));
    assert!(lineas[2].contains("molinete=2 -> INGRESO PERMITIDO"));
    assert!(lineas[3].contains("(solicitud inválida) -> ERROR:"));
}

#[test]
fn el_estado_lo_contesta_cualquier_nodo_sin_redirigir() {
    let estado_de = |sesion: &SesionCliente| match sesion
        .procesar_solicitud(SolicitudCliente::ConsultarEstado)
    {
        RespuestaServidor::EstadoNodo(estado) => estado,
        otra => panic!("se esperaba EstadoNodo, no {otra:?}"),
    };

    let lider = SesionCliente::nuevo(motor()).con_cluster(estado_de_lider());
    let replica = SesionCliente::nuevo(motor()).con_cluster(estado_de_replica(Some(8084)));
    let sin_lider = SesionCliente::nuevo(motor()).con_cluster(estado_de_replica(None));
    let unico = SesionCliente::nuevo(motor());

    let e = estado_de(&lider);
    assert_eq!(
        (e.nodo_id, e.es_lider, e.lider_id),
        (Some(3), true, Some(3))
    );
    let e = estado_de(&replica);
    assert_eq!(
        (
            e.nodo_id,
            e.es_lider,
            e.lider_id,
            e.direccion_lider.as_deref()
        ),
        (Some(1), false, Some(3), Some("127.0.0.1:8084"))
    );
    let e = estado_de(&sin_lider);
    assert_eq!(
        (e.es_lider, e.lider_id, e.direccion_lider),
        (false, None, None)
    );
    let e = estado_de(&unico);
    assert_eq!((e.nodo_id, e.es_lider), (None, true));
}

#[test]
fn si_la_traza_no_da_abasto_descarta_y_avisa_sin_frenar_a_nadie() {
    let entregadas = Arc::new(Mutex::new(Vec::<String>::new()));
    let destino = Arc::clone(&entregadas);
    let traza = TrazaPeticiones::con_destino("nodo", 1, false, move |linea| {
        thread::sleep(Duration::from_millis(100));
        destino.lock().expect("lock").push(linea.to_owned());
    });

    let inicio = Instant::now();
    for _ in 0..200 {
        traza.registrar("ListarEventos", "1 evento(s)", Duration::from_millis(1));
    }
    assert!(inicio.elapsed() < Duration::from_secs(1));
    assert!(traza.omitidas_pendientes() > 0);
    let lineas = esperar_hasta(&entregadas, |linea| linea.contains("sin mostrar"));
    assert!(lineas.iter().any(|linea| linea.contains("sin mostrar")));
}

#[test]
fn con_muchos_hilos_a_la_vez_no_se_pierden_ni_se_mezclan_lineas() {
    const HILOS: usize = 16;
    const PETICIONES: usize = 50;
    let (traza, lineas) = TrazaPeticiones::en_memoria(HILOS * PETICIONES);
    let sesion = Arc::new(SesionCliente::nuevo(motor()).con_traza(Arc::new(traza)));
    let barrera = Barrier::new(HILOS);
    let hechas = AtomicUsize::new(0);

    thread::scope(|s| {
        for _ in 0..HILOS {
            let (sesion, barrera, hechas) = (&sesion, &barrera, &hechas);
            s.spawn(move || {
                barrera.wait();
                for _ in 0..PETICIONES {
                    sesion.procesar_linea(r#"{"tipo":"ListarEventos"}"#);
                    hechas.fetch_add(1, Ordering::SeqCst);
                }
            });
        }
    });

    let esperadas = HILOS * PETICIONES;
    assert_eq!(hechas.load(Ordering::SeqCst), esperadas);
    let lineas = esperar_lineas(&lineas, esperadas);
    assert_eq!(lineas.len(), esperadas);
    assert!(lineas
        .iter()
        .all(|l| l.starts_with("[petición] ") && l.ends_with(" ms)")));
}

#[test]
fn el_hilo_escritor_pliega_una_rafaga_real_sin_perder_ninguna_peticion() {
    let (traza, lineas) = TrazaPeticiones::en_memoria_plegando(1_000);

    traza.registrar(
        "ReservarAsientos evento=1 asientos=[1] cliente=1",
        "COMPRA OK TX-1-P1 (1 ticket(s))",
        Duration::from_millis(1),
    );
    for cliente in 2..=200 {
        traza.registrar(
            &format!("ReservarAsientos evento=1 asientos=[1] cliente={cliente}"),
            "COMPRA RECHAZADA: ya no se encuentra libre",
            Duration::from_millis(1),
        );
    }

    let lineas = esperar_hasta(&lineas, |l| l.contains("más como la anterior"));
    let total: usize = lineas
        .iter()
        .map(|linea| match linea.split("… y ").nth(1) {
            Some(resto) => resto
                .split(' ')
                .next()
                .and_then(|n| n.parse().ok())
                .unwrap_or(0),
            None => 1,
        })
        .sum();
    assert_eq!(total, 200, "{lineas:#?}");
    assert!(lineas.len() < 40, "no se plegó: {} líneas", lineas.len());
    assert!(lineas.iter().any(|l| l.contains("COMPRA OK TX-1-P1")));
}
