//! Pruebas del notificador de mail TCP contra un servidor falso y contra el mock real.

mod falsos;

use falsos::procesador_falso::{direccion_sin_procesador, ProcesadorFalso};
use std::fs;
use std::net::TcpStream;
use std::thread;
use std::time::{Duration, Instant};
use tp_besteffort::compra::{NotificadorMail, NotificadorMailTcp, ResultadoNotificacion};
use tp_besteffort::constantes::HOST_LOCAL_LOOPBACK;
use tp_besteffort::mocks::{ConfiguracionMockMail, ServidorMockMail};
use tp_besteffort::protocolo::{RespuestaMailJson, SolicitudMailJson};

const TIMEOUT: Duration = Duration::from_millis(300);
const PUERTO_MOCK_FALLA_INICIAL: u16 = 19021;
const PUERTO_MOCK_LENTO: u16 = 19022;
const ESPERA_MAXIMA_MS: u64 = 3_000;
const PAUSA_MS: u64 = 10;

fn solicitud() -> SolicitudMailJson {
    SolicitudMailJson::nuevo(
        "hincha@fiuba.ar",
        1,
        vec![10, 11],
        vec!["EV1-S10-P1".into(), "EV1-S11-P1".into()],
    )
}

fn linea(respuesta: &RespuestaMailJson) -> String {
    serde_json::to_string(respuesta).expect("la respuesta se serializa")
}

fn notificador(direccion: &str) -> NotificadorMailTcp {
    NotificadorMailTcp::nuevo(direccion, TIMEOUT)
}

fn es_fallido(resultado: &ResultadoNotificacion) -> bool {
    matches!(resultado, ResultadoNotificacion::Fallido { .. })
}

/// Levanta el mock real de mail en un hilo y espera hasta que acepte conexiones.
fn levantar_mock(config: ConfiguracionMockMail) {
    let puerto = config.puerto;
    let servidor = ServidorMockMail::nuevo(config);
    thread::spawn(move || {
        let _ = servidor.iniciar();
    });
    let limite = Instant::now() + Duration::from_millis(ESPERA_MAXIMA_MS);
    while TcpStream::connect((HOST_LOCAL_LOOPBACK, puerto)).is_err() {
        assert!(Instant::now() < limite, "el mock no empezó a escuchar");
        thread::sleep(Duration::from_millis(PAUSA_MS));
    }
}

/// Ruta de un log propio del test, en el directorio temporal y sin restos de corridas previas.
fn ruta_log_temporal(nombre: &str) -> String {
    let ruta = std::env::temp_dir().join(format!("tp_besteffort_notificador_tcp_{nombre}.log"));
    let _ = fs::remove_file(&ruta);
    ruta.to_string_lossy().into_owned()
}

#[test]
fn enviado_se_traduce_y_el_servidor_recibe_el_mail() {
    let servidor = ProcesadorFalso::respondiendo(linea(&RespuestaMailJson::exitoso()));

    let resultado = notificador(servidor.direccion()).notificar(&solicitud());

    assert_eq!(resultado, ResultadoNotificacion::Entregado);
    let recibida = servidor.solicitud_recibida();
    assert_eq!(
        serde_json::from_str::<SolicitudMailJson>(&recibida).expect("JSON de mail"),
        solicitud()
    );
}

#[test]
fn una_respuesta_de_error_es_fallida_y_conserva_el_motivo() {
    let servidor = ProcesadorFalso::respondiendo(linea(&RespuestaMailJson::fallido("buzón lleno")));

    let resultado = notificador(servidor.direccion()).notificar(&solicitud());

    assert_eq!(
        resultado,
        ResultadoNotificacion::Fallido {
            motivo: "buzón lleno".to_owned()
        }
    );
}

#[test]
fn si_no_hay_servidor_es_fallido() {
    let resultado = notificador(&direccion_sin_procesador()).notificar(&solicitud());

    assert!(es_fallido(&resultado));
}

#[test]
fn si_el_servidor_corta_la_conexion_es_fallido() {
    let servidor = ProcesadorFalso::que_corta();

    let resultado = notificador(servidor.direccion()).notificar(&solicitud());

    assert!(es_fallido(&resultado));
}

#[test]
fn una_respuesta_ilegible_es_fallida() {
    let servidor = ProcesadorFalso::respondiendo(String::from("esto no es json"));

    let resultado = notificador(servidor.direccion()).notificar(&solicitud());

    assert!(es_fallido(&resultado));
}

#[test]
fn si_el_servidor_no_responde_es_fallido_dentro_del_timeout() {
    let servidor = ProcesadorFalso::en_silencio(Duration::from_secs(2));
    let inicio = Instant::now();

    let resultado = notificador(servidor.direccion()).notificar(&solicitud());

    assert!(es_fallido(&resultado));
    assert!(
        inicio.elapsed() < Duration::from_secs(1),
        "tardó {:?}",
        inicio.elapsed()
    );
}

#[test]
fn contra_el_mock_real_con_falla_inicial_falla_y_despues_entrega() {
    levantar_mock(ConfiguracionMockMail {
        puerto: PUERTO_MOCK_FALLA_INICIAL,
        ruta_log: ruta_log_temporal("falla_inicial"),
        fallar_primeros: 1,
        ..ConfiguracionMockMail::default()
    });
    let notificador = notificador(&format!(
        "{HOST_LOCAL_LOOPBACK}:{PUERTO_MOCK_FALLA_INICIAL}"
    ));

    let primero = notificador.notificar(&solicitud());
    let segundo = notificador.notificar(&solicitud());

    assert!(es_fallido(&primero), "primero: {primero:?}");
    assert_eq!(segundo, ResultadoNotificacion::Entregado);
}

#[test]
fn un_timeout_no_impide_que_el_mock_termine_registrando_el_mail() {
    // La latencia del mock supera el timeout del cliente: el cliente da el envío por
    // fallido, pero el mock igual lo registra. Un reintento produciría un mail duplicado.
    let ruta = ruta_log_temporal("lento");
    levantar_mock(ConfiguracionMockMail {
        puerto: PUERTO_MOCK_LENTO,
        ruta_log: ruta.clone(),
        latencia_ms: 600,
        ..ConfiguracionMockMail::default()
    });
    let notificador = NotificadorMailTcp::nuevo(
        format!("{HOST_LOCAL_LOOPBACK}:{PUERTO_MOCK_LENTO}"),
        Duration::from_millis(100),
    );

    let resultado = notificador.notificar(&solicitud());

    assert!(es_fallido(&resultado), "resultado: {resultado:?}");
    let limite = Instant::now() + Duration::from_millis(ESPERA_MAXIMA_MS);
    loop {
        let log = fs::read_to_string(&ruta).unwrap_or_default();
        if log.contains("hincha@fiuba.ar") {
            break;
        }
        assert!(Instant::now() < limite, "el mock nunca registró el mail");
        thread::sleep(Duration::from_millis(PAUSA_MS));
    }
}
