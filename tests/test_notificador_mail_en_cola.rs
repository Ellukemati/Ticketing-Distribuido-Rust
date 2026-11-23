//! Pruebas del notificador de mail con cola acotada, hilos propios y reintentos.

mod falsos;

use falsos::notificador_mail_falso::NotificadorMailFalso;
use std::collections::HashSet;
use std::fs;
use std::sync::mpsc;
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};
use tp_besteffort::compra::{
    ConfiguracionColaMail, NotificadorMail, NotificadorMailEnCola, ResultadoNotificacion,
};
use tp_besteffort::protocolo::SolicitudMailJson;

const ESPERA_MAXIMA: Duration = Duration::from_secs(5);
const PAUSA: Duration = Duration::from_millis(5);
const ESPERA_REINTENTO_TEST: Duration = Duration::from_millis(10);
const HILOS_PRODUCTORES: usize = 8;
const MAILS_POR_PRODUCTOR: usize = 25;

fn mail(destino: &str) -> SolicitudMailJson {
    SolicitudMailJson::nuevo(destino, 1, vec![10], vec!["EV1-S10-P1".into()])
}

/// Ruta de un log de fallidos propio del test, sin restos de corridas previas.
fn ruta_fallidos(nombre: &str) -> String {
    let ruta = std::env::temp_dir().join(format!("tp_besteffort_cola_mail_{nombre}.jsonl"));
    let _ = fs::remove_file(&ruta);
    ruta.to_string_lossy().into_owned()
}

/// Configuración rápida para tests: esperas cortas y un log de fallidos propio.
fn config(nombre: &str, capacidad: usize, hilos: usize) -> ConfiguracionColaMail {
    ConfiguracionColaMail {
        capacidad,
        hilos,
        intentos_maximos: 5,
        espera_inicial: ESPERA_REINTENTO_TEST,
        ruta_fallidos: ruta_fallidos(nombre),
    }
}

/// Líneas del log de fallidos; vacío si todavía no existe.
fn fallidos(config: &ConfiguracionColaMail) -> Vec<String> {
    fs::read_to_string(&config.ruta_fallidos)
        .unwrap_or_default()
        .lines()
        .map(str::to_owned)
        .collect()
}

/// Espera hasta que se cumpla la condición; si no se cumple a tiempo, falla el test.
fn esperar_hasta(descripcion: &str, condicion: impl Fn() -> bool) {
    let limite = Instant::now() + ESPERA_MAXIMA;
    while !condicion() {
        assert!(
            Instant::now() < limite,
            "no se cumplió a tiempo: {descripcion}"
        );
        thread::sleep(PAUSA);
    }
}

/// Abre la compuerta del notificador falso cuando sale de alcance, incluso por un pánico.
struct AbreCompuertaAlSalir(Arc<NotificadorMailFalso>);

impl Drop for AbreCompuertaAlSalir {
    fn drop(&mut self) {
        self.0.abrir_compuerta();
    }
}

/// Arma la cola sobre `falso` y devuelve ambos, con el falso también visible desde el test.
fn cola_sobre(
    falso: NotificadorMailFalso,
    config: &ConfiguracionColaMail,
) -> (Arc<NotificadorMailFalso>, NotificadorMailEnCola) {
    let falso = Arc::new(falso);
    let interno: Arc<dyn NotificadorMail> = Arc::clone(&falso) as Arc<dyn NotificadorMail>;
    let cola = NotificadorMailEnCola::nuevo(interno, config.clone()).expect("configuración válida");
    (falso, cola)
}

#[test]
fn notificar_no_bloquea_aunque_el_envio_sea_lento() {
    let config = config("no_bloquea", 10, 1);
    let (falso, cola) = cola_sobre(
        NotificadorMailFalso::que_entrega().con_latencia(Duration::from_millis(300)),
        &config,
    );
    let inicio = Instant::now();

    let resultado = cola.notificar(&mail("a@fiuba.ar"));

    assert_eq!(resultado, ResultadoNotificacion::Encolado);
    assert!(
        inicio.elapsed() < Duration::from_millis(100),
        "notificar tardó {:?}",
        inicio.elapsed()
    );
    esperar_hasta("el mail se entrega", || falso.entregadas().len() == 1);
}

#[test]
fn el_mail_encolado_llega_al_notificador_interno() {
    let config = config("entrega", 10, 4);
    let (falso, cola) = cola_sobre(NotificadorMailFalso::que_entrega(), &config);

    cola.notificar(&mail("a@fiuba.ar"));

    esperar_hasta("el mail se entrega", || falso.entregadas().len() == 1);
    assert_eq!(falso.entregadas(), vec![mail("a@fiuba.ar")]);
    assert!(fallidos(&config).is_empty());
}

#[test]
fn si_el_interno_falla_dos_veces_se_entrega_al_tercer_intento() {
    let config = config("reintenta", 10, 1);
    let (falso, cola) = cola_sobre(NotificadorMailFalso::fallando_las_primeras(2), &config);

    cola.notificar(&mail("a@fiuba.ar"));

    esperar_hasta("el mail se entrega", || falso.entregadas().len() == 1);
    assert_eq!(falso.llamadas(), 3);
    assert!(fallidos(&config).is_empty());
}

#[test]
fn si_se_agotan_los_intentos_el_mail_queda_en_el_log_de_fallidos() {
    let config = config("agota", 10, 1);
    let (falso, cola) = cola_sobre(NotificadorMailFalso::siempre_fallando(), &config);

    cola.notificar(&mail("perdido@fiuba.ar"));

    esperar_hasta("el mail se registra como fallido", || {
        !fallidos(&config).is_empty()
    });
    assert_eq!(falso.llamadas(), 5);
    let lineas = fallidos(&config);
    assert_eq!(lineas.len(), 1);
    assert!(
        lineas[0].contains("perdido@fiuba.ar"),
        "línea: {}",
        lineas[0]
    );
    assert!(lineas[0].contains("falla simulada"), "línea: {}", lineas[0]);
    assert!(falso.entregadas().is_empty());
}

#[test]
fn con_la_cola_llena_notificar_falla_sin_bloquear_y_deja_el_mail_en_el_log() {
    let config = config("llena", 2, 1);
    let (falso, cola) = cola_sobre(NotificadorMailFalso::que_entrega().bloqueado(), &config);
    // Se declara después de `cola`, así que se suelta antes: si el test falla a medias, abre
    // la compuerta y el cierre de la cola no espera para siempre a un hilo bloqueado.
    let _abre_al_salir = AbreCompuertaAlSalir(Arc::clone(&falso));

    // El único hilo toma el primer mail y queda bloqueado dentro del interno.
    assert_eq!(
        cola.notificar(&mail("1@fiuba.ar")),
        ResultadoNotificacion::Encolado
    );
    esperar_hasta("el hilo toma el primer mail", || falso.llamadas() == 1);
    // Los dos siguientes llenan la cola (capacidad 2).
    assert_eq!(
        cola.notificar(&mail("2@fiuba.ar")),
        ResultadoNotificacion::Encolado
    );
    assert_eq!(
        cola.notificar(&mail("3@fiuba.ar")),
        ResultadoNotificacion::Encolado
    );

    let inicio = Instant::now();
    let resultado = cola.notificar(&mail("4@fiuba.ar"));

    match resultado {
        ResultadoNotificacion::Fallido { motivo } => {
            assert!(motivo.contains("llena"), "motivo: {motivo}");
        }
        otro => panic!("se esperaba Fallido y llegó {otro:?}"),
    }
    assert!(
        inicio.elapsed() < Duration::from_millis(100),
        "notificar tardó {:?}",
        inicio.elapsed()
    );
    let lineas = fallidos(&config);
    assert_eq!(lineas.len(), 1);
    assert!(lineas[0].contains("4@fiuba.ar"), "línea: {}", lineas[0]);

    // Al liberar el interno se entregan los tres que sí habían entrado.
    falso.abrir_compuerta();
    esperar_hasta("se entregan los tres", || falso.entregadas().len() == 3);
}

#[test]
fn con_muchos_productores_a_la_vez_no_se_pierde_ni_se_duplica_ningun_mail() {
    let config = config("concurrencia", 1500, 4);
    let (falso, cola) = cola_sobre(NotificadorMailFalso::que_entrega(), &config);
    let total = HILOS_PRODUCTORES * MAILS_POR_PRODUCTOR;

    thread::scope(|scope| {
        for productor in 0..HILOS_PRODUCTORES {
            let cola = &cola;
            scope.spawn(move || {
                for numero in 0..MAILS_POR_PRODUCTOR {
                    let resultado = cola.notificar(&mail(&format!("p{productor}-{numero}@x.ar")));
                    assert_eq!(resultado, ResultadoNotificacion::Encolado);
                }
            });
        }
    });

    esperar_hasta("se entregan todos", || falso.entregadas().len() == total);
    let destinos: HashSet<String> = falso
        .entregadas()
        .into_iter()
        .map(|solicitud| solicitud.email_destino)
        .collect();
    assert_eq!(destinos.len(), total, "hubo duplicados o faltantes");
    assert!(fallidos(&config).is_empty());
}

#[test]
fn con_un_solo_hilo_los_mails_salen_en_orden() {
    let config = config("orden", 100, 1);
    let (falso, cola) = cola_sobre(NotificadorMailFalso::que_entrega(), &config);
    let esperados: Vec<SolicitudMailJson> = (0..20).map(|n| mail(&format!("{n}@x.ar"))).collect();

    for solicitud in &esperados {
        cola.notificar(solicitud);
    }

    esperar_hasta("se entregan todos", || falso.entregadas().len() == 20);
    assert_eq!(falso.entregadas(), esperados);
}

#[test]
fn al_cerrar_los_pendientes_que_se_pueden_entregar_se_entregan() {
    let config = config("cierre_ok", 100, 4);
    let (falso, cola) = cola_sobre(
        NotificadorMailFalso::que_entrega().con_latencia(Duration::from_millis(5)),
        &config,
    );
    for numero in 0..30 {
        cola.notificar(&mail(&format!("{numero}@x.ar")));
    }

    drop(cola);

    assert_eq!(falso.entregadas().len(), 30);
}

#[test]
fn cerrar_con_el_servicio_caido_no_se_cuelga_y_no_pierde_ningun_mail() {
    let mut config = config("cierre_caido", 100, 4);
    // Con esperas largas, drenar la cola con todos sus reintentos tardaría muchísimo.
    config.espera_inicial = Duration::from_millis(200);
    let (_falso, cola) = cola_sobre(NotificadorMailFalso::siempre_fallando(), &config);
    for numero in 0..50 {
        cola.notificar(&mail(&format!("{numero}@x.ar")));
    }

    let (avisar, cerrado) = mpsc::channel();
    thread::spawn(move || {
        drop(cola);
        let _ = avisar.send(());
    });

    cerrado
        .recv_timeout(ESPERA_MAXIMA)
        .expect("cerrar la cola no debería colgarse");
    assert_eq!(
        fallidos(&config).len(),
        50,
        "todos deben quedar registrados"
    );
}

#[test]
fn una_configuracion_invalida_se_rechaza() {
    let interno: Arc<dyn NotificadorMail> = Arc::new(NotificadorMailFalso::que_entrega());

    for invalida in [
        ConfiguracionColaMail {
            hilos: 0,
            ..config("invalida_hilos", 10, 1)
        },
        ConfiguracionColaMail {
            capacidad: 0,
            ..config("invalida_capacidad", 10, 1)
        },
        ConfiguracionColaMail {
            intentos_maximos: 0,
            ..config("invalida_intentos", 10, 1)
        },
    ] {
        assert!(NotificadorMailEnCola::nuevo(Arc::clone(&interno), invalida).is_err());
    }
}
