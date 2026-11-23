//! Pruebas de la traza de peticiones y de la consulta de estado del nodo.

mod falsos;

use falsos::servidor_async::{estado_de_lider, estado_de_replica};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Barrier, Mutex};
use std::thread;
use std::time::{Duration, Instant};
use tp_besteffort::concurrencia::MotorMutex;
use tp_besteffort::dominio::{Evento, MotorReserva};
use tp_besteffort::protocolo::{RespuestaServidor, SolicitudCliente};
use tp_besteffort::red::{ConfigRed, LineaTraza, SesionCliente, TrazaPeticiones};

/// Tiempo máximo que se espera a que el hilo escritor entregue las líneas.
const ESPERA: Duration = Duration::from_secs(5);

fn motor() -> Arc<dyn MotorReserva> {
    let evento = Evento::nuevo(1, "Final", 4, 5).expect("grilla válida");
    Arc::new(MotorMutex::nuevo(vec![evento]))
}

/// Espera hasta que alguna línea cumpla `condicion` y devuelve una copia de todas.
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

/// Espera hasta que haya al menos `cantidad` líneas y devuelve una copia de todas.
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
fn cada_peticion_deja_una_linea_con_la_solicitud_la_respuesta_y_el_tiempo() {
    let (sesion, lineas) = sesion_con_traza();

    sesion.procesar_linea(r#"{"tipo":"SugerirAsientos","evento_id":1,"cantidad":3}"#);
    sesion.procesar_linea(
        r#"{"tipo":"ReservarAsientos","evento_id":1,"asientos":[1,2,3],"cliente_id":7}"#,
    );
    sesion.procesar_linea(
        r#"{"tipo":"ReservarAsientos","evento_id":1,"asientos":[3,4],"cliente_id":8}"#,
    );
    sesion.procesar_linea(
        r#"{"tipo":"ValidarIngreso","evento_id":1,"ticket_id":"EV1-S1-P1","molinete_id":2}"#,
    );
    sesion.procesar_linea(
        r#"{"tipo":"ValidarIngreso","evento_id":1,"ticket_id":"EV1-S1-P1","molinete_id":3}"#,
    );

    let lineas = esperar_lineas(&lineas, 5);
    assert_eq!(lineas.len(), 5, "{lineas:#?}");
    assert!(
        lineas.iter().all(|l| l.starts_with("[petición] ")),
        "{lineas:#?}"
    );
    assert!(lineas[0].contains("SugerirAsientos evento=1 cantidad=3 -> asientos [1, 2, 3]"));
    assert!(lineas[1].contains(
        "ReservarAsientos evento=1 asientos=[1, 2, 3] cliente=7 -> COMPRA OK TX-1-P1 (3 ticket(s))"
    ));
    assert!(
        lineas[2].contains("cliente=8 -> COMPRA RECHAZADA:"),
        "{}",
        lineas[2]
    );
    assert!(lineas[3].contains("molinete=2 -> INGRESO PERMITIDO"));
    assert!(lineas[4].contains("molinete=3 -> INGRESO DENEGADO:"));
    // Cada línea informa cuánto tardó.
    assert!(lineas.iter().all(|l| l.contains(" ms)")), "{lineas:#?}");
}

#[test]
fn una_solicitud_invalida_tambien_queda_en_la_traza() {
    let (sesion, lineas) = sesion_con_traza();

    sesion.procesar_linea("esto no es json");

    let lineas = esperar_lineas(&lineas, 1);
    assert!(
        lineas[0].contains("(solicitud inválida) -> ERROR:"),
        "{lineas:#?}"
    );
}

#[test]
fn una_replica_muestra_la_redireccion_al_lider() {
    let (traza, lineas) = TrazaPeticiones::en_memoria(100);
    let estado = estado_de_replica(Some(8084));
    let sesion = SesionCliente::nuevo(motor())
        .con_cluster(estado)
        .con_traza(Arc::new(traza));

    sesion.procesar_linea(r#"{"tipo":"ListarEventos"}"#);

    let lineas = esperar_lineas(&lineas, 1);
    assert!(
        lineas[0].contains("ListarEventos -> NoSoyLider (líder #3 en 127.0.0.1:8084)"),
        "{lineas:#?}"
    );
}

#[test]
fn sin_traza_la_sesion_responde_igual() {
    let sin_traza = SesionCliente::nuevo(motor());
    let (con_traza, _) = sesion_con_traza();
    let linea = r#"{"tipo":"ListarEventos"}"#;

    assert_eq!(
        sin_traza.procesar_linea(linea),
        con_traza.procesar_linea(linea)
    );
}

#[test]
fn la_consulta_de_estado_no_aparece_en_la_traza() {
    let (sesion, lineas) = sesion_con_traza();

    let respuesta = sesion.procesar_linea(r#"{"tipo":"ConsultarEstado"}"#);
    sesion.procesar_linea(r#"{"tipo":"ListarEventos"}"#);

    assert!(respuesta.contains(r#""tipo":"EstadoNodo""#), "{respuesta}");
    let lineas = esperar_lineas(&lineas, 1);
    // Solo quedó la de ListarEventos: el estado es ruido de monitoreo.
    assert_eq!(lineas.len(), 1, "{lineas:#?}");
    assert!(lineas[0].contains("ListarEventos"));
}

#[test]
fn las_consultas_de_analytics_tampoco_aparecen_en_la_traza() {
    // Una terminal de analytics consulta cada segundo: si se mostrara, taparía todo lo demás.
    let (sesion, lineas) = sesion_con_traza();

    for _ in 0..20 {
        sesion.procesar_linea(r#"{"tipo":"ConsultarAnalytics"}"#);
    }
    sesion.procesar_linea(r#"{"tipo":"ListarEventos"}"#);

    let lineas = esperar_lineas(&lineas, 1);
    assert_eq!(lineas.len(), 1, "{lineas:#?}");
    assert!(lineas[0].contains("ListarEventos"));
}

fn estado_de(sesion: &SesionCliente) -> tp_besteffort::protocolo::EstadoNodoJson {
    match sesion.procesar_solicitud(SolicitudCliente::ConsultarEstado) {
        RespuestaServidor::EstadoNodo(estado) => estado,
        otra => panic!("se esperaba el estado del nodo, no {otra:?}"),
    }
}

#[test]
fn el_estado_lo_contesta_cualquier_nodo_sin_redirigir() {
    let lider = SesionCliente::nuevo(motor()).con_cluster(estado_de_lider());
    let replica = SesionCliente::nuevo(motor()).con_cluster(estado_de_replica(Some(8084)));
    let sin_lider = SesionCliente::nuevo(motor()).con_cluster(estado_de_replica(None));
    let unico = SesionCliente::nuevo(motor());

    let estado = estado_de(&lider);
    assert_eq!(
        (estado.nodo_id, estado.es_lider, estado.lider_id),
        (Some(3), true, Some(3))
    );
    let estado = estado_de(&replica);
    assert_eq!(
        (estado.nodo_id, estado.es_lider, estado.lider_id),
        (Some(1), false, Some(3))
    );
    assert_eq!(estado.direccion_lider.as_deref(), Some("127.0.0.1:8084"));
    let estado = estado_de(&sin_lider);
    assert_eq!(
        (estado.es_lider, estado.lider_id, estado.direccion_lider),
        (false, None, None)
    );
    let estado = estado_de(&unico);
    assert_eq!((estado.nodo_id, estado.es_lider), (None, true));
}

/// El punto central del diseño: la traza no frena a quien atiende las peticiones. Con una cola
/// de una sola línea y un destino lentísimo, registrar sigue siendo inmediato y lo que no
/// entra se descarta y se informa.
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
    let demora = inicio.elapsed();

    // 200 líneas con un destino de 100 ms cada una tardarían 20 s si hubiera que esperarlo.
    assert!(
        demora < Duration::from_secs(1),
        "registrar esperó al destino: {demora:?}"
    );
    assert!(traza.omitidas_pendientes() > 0);
    // No se puede saber cuántas líneas llegan a entregarse (depende de cuándo arranca el hilo
    // escritor), pero el aviso de las descartadas tiene que aparecer siempre.
    let lineas = esperar_hasta(&entregadas, |linea| linea.contains("sin mostrar"));
    assert!(
        lineas.iter().any(|linea| linea.contains("sin mostrar")),
        "no se avisó de las descartadas: {lineas:#?}"
    );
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
    // Todas completas: ninguna quedó cortada ni mezclada con otra.
    for linea in &lineas {
        assert!(
            linea.starts_with("[petición] ")
                && linea.contains(" nodo | ListarEventos -> 1 evento(s) (")
                && linea.ends_with(" ms)"),
            "línea mal formada: {linea:?}"
        );
    }
}

#[test]
fn trazar_se_activa_por_linea_de_comandos_y_esta_apagado_por_defecto() {
    assert!(!ConfigRed::default().trazar_peticiones);

    let args: Vec<String> = ["nodo_backend", "--config", "config.ini", "--trazar"]
        .map(String::from)
        .to_vec();
    let config = ConfigRed::desde_argumentos(&args).expect("leer configuración");

    assert!(config.trazar_peticiones);
}

fn linea(etiqueta: &str, solicitud: &str, respuesta: &str) -> LineaTraza {
    LineaTraza {
        hora: String::from("12:00:00.000"),
        etiqueta: etiqueta.to_owned(),
        solicitud: solicitud.to_owned(),
        respuesta: respuesta.to_owned(),
        duracion: Duration::from_millis(2),
    }
}

/// Una ráfaga como la de 100 clientes por los mismos asientos: una compra buena y muchas rechazadas.
fn rafaga_de_compras(rechazadas: usize) -> Vec<LineaTraza> {
    let mut lineas = vec![linea(
        "nodo 3",
        "ReservarAsientos evento=1 asientos=[1, 2, 3] cliente=1",
        "COMPRA OK TX-1-P1 (3 ticket(s))",
    )];
    for cliente in 2..2 + rechazadas {
        lineas.push(linea(
            "nodo 3",
            &format!("ReservarAsientos evento=1 asientos=[1, 2, 3] cliente={cliente}"),
            &format!("COMPRA RECHAZADA: El asiento #{cliente} ya no se encuentra libre"),
        ));
    }
    lineas
}

#[test]
fn una_tanda_corta_se_muestra_entera() {
    let tanda = rafaga_de_compras(5);

    let lineas = TrazaPeticiones::plegar(&tanda);

    assert_eq!(lineas.len(), 6, "{lineas:#?}");
    assert!(lineas.iter().all(|l| !l.contains("más como la anterior")));
}

#[test]
fn una_rafaga_larga_se_pliega_y_la_compra_exitosa_queda_a_la_vista() {
    let tanda = rafaga_de_compras(99);

    let lineas = TrazaPeticiones::plegar(&tanda);

    // Cien peticiones se resumen en tres líneas: la compra buena, la primera rechazada y el
    // contador de las otras 98.
    assert_eq!(lineas.len(), 3, "{lineas:#?}");
    assert!(lineas[0].contains("COMPRA OK TX-1-P1"), "{lineas:#?}");
    assert!(lineas[1].contains("COMPRA RECHAZADA"), "{lineas:#?}");
    assert!(
        lineas[2].contains(
            "… y 98 más como la anterior (nodo 3 | ReservarAsientos -> COMPRA RECHAZADA)"
        ),
        "{lineas:#?}"
    );
}

#[test]
fn el_plegado_separa_por_nodo_por_operacion_y_por_resultado() {
    let mut tanda = Vec::new();
    for molinete in 0..30 {
        tanda.push(linea(
            "nodo 2",
            &format!("ValidarIngreso evento=1 ticket=EV1-S1-P1 molinete={molinete}"),
            "NoSoyLider (líder #3 en 127.0.0.1:8084)",
        ));
    }
    tanda.push(linea(
        "nodo 3",
        "ValidarIngreso evento=1 ticket=EV1-S1-P1 molinete=7",
        "INGRESO PERMITIDO",
    ));
    for molinete in 0..20 {
        tanda.push(linea(
            "nodo 3",
            &format!("ValidarIngreso evento=1 ticket=EV1-S1-P1 molinete={molinete}"),
            "INGRESO DENEGADO: Ticket inválido, de otro evento o ya utilizado",
        ));
    }

    let lineas = TrazaPeticiones::plegar(&tanda);

    // Tres tipos de resultado distintos: redirección (30), permitido (1) y denegado (20).
    assert_eq!(lineas.len(), 5, "{lineas:#?}");
    assert!(lineas
        .iter()
        .any(|l| l.contains("y 29 más como la anterior (nodo 2 | ValidarIngreso -> NoSoyLider)")));
    assert!(lineas.iter().any(|l| l.contains("INGRESO PERMITIDO")));
    assert!(lineas
        .iter()
        .any(|l| l
            .contains("y 19 más como la anterior (nodo 3 | ValidarIngreso -> INGRESO DENEGADO)")));
}

#[test]
fn las_compras_exitosas_con_distinto_ticket_se_pliegan_como_una_sola_clase() {
    let tanda: Vec<LineaTraza> = (0..40)
        .map(|n| {
            linea(
                "nodo 3",
                &format!("ReservarAsientos evento=1 asientos=[{n}] cliente={n}"),
                &format!("COMPRA OK TX-1-P{n} (1 ticket(s))"),
            )
        })
        .collect();

    let lineas = TrazaPeticiones::plegar(&tanda);

    assert_eq!(lineas.len(), 2, "{lineas:#?}");
    assert!(
        lineas[1].contains("y 39 más como la anterior (nodo 3 | ReservarAsientos -> COMPRA OK)")
    );
}

/// Cuenta las peticiones que representan unas líneas ya plegadas: las que se muestran enteras
/// más las que dicen "y N más".
fn peticiones_representadas(lineas: &[String]) -> usize {
    lineas
        .iter()
        .map(|linea| match linea.split("… y ").nth(1) {
            Some(resto) => resto
                .split(' ')
                .next()
                .and_then(|n| n.parse().ok())
                .unwrap_or(0),
            None => 1,
        })
        .sum()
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
    // Pase lo que pase con la planificación de los hilos, nada se pierde y se resume mucho.
    assert_eq!(peticiones_representadas(&lineas), 200, "{lineas:#?}");
    assert!(lineas.len() < 40, "no se plegó: {} líneas", lineas.len());
    assert!(
        lineas.iter().any(|l| l.contains("COMPRA OK TX-1-P1")),
        "{lineas:#?}"
    );
}

#[test]
fn las_peticiones_espaciadas_en_el_tiempo_nunca_se_pliegan() {
    let (traza, lineas) = TrazaPeticiones::en_memoria_plegando(100);

    for n in 0..12 {
        traza.registrar(
            &format!("ListarEventos {n}"),
            "1 evento(s)",
            Duration::from_millis(1),
        );
        thread::sleep(Duration::from_millis(70));
    }

    let lineas = esperar_lineas(&lineas, 12);
    assert_eq!(lineas.len(), 12, "{lineas:#?}");
    assert!(lineas.iter().all(|l| !l.contains("más como la anterior")));
}

#[test]
fn sin_plegar_se_muestra_una_linea_por_peticion() {
    let (traza, lineas) = TrazaPeticiones::en_memoria(1_000);

    for cliente in 0..100 {
        traza.registrar(
            &format!("ValidarIngreso ticket=T molinete={cliente}"),
            "INGRESO DENEGADO: ya usado",
            Duration::from_millis(1),
        );
    }

    let lineas = esperar_lineas(&lineas, 100);
    assert_eq!(lineas.len(), 100);
    assert!(lineas.iter().all(|l| !l.contains("más como la anterior")));
}

#[test]
fn trazar_todo_activa_la_traza_sin_plegar() {
    let args = |extra: &str| -> Vec<String> {
        ["nodo_backend", "--config", "config.ini", extra]
            .map(String::from)
            .to_vec()
    };

    let plegando = ConfigRed::desde_argumentos(&args("--trazar")).expect("leer configuración");
    let completa = ConfigRed::desde_argumentos(&args("--trazar-todo")).expect("leer configuración");

    assert!(plegando.trazar_peticiones && !plegando.trazar_todo);
    assert!(completa.trazar_peticiones && completa.trazar_todo);
}
