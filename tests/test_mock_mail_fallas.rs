//! Pruebas de la simulación de latencia y fallas del mock de mail.

use std::fs;
use std::io::{BufRead, BufReader, Write};
use std::net::TcpStream;
use std::sync::Barrier;
use std::thread;
use std::time::{Duration, Instant};
use tp_besteffort::constantes::{HOST_LOCAL_LOOPBACK, LATENCIA_MS_MAIL_DEFAULT};
use tp_besteffort::mocks::{ConfiguracionMockMail, ServidorMockMail};
use tp_besteffort::protocolo::{RespuestaMailJson, SolicitudMailJson};

const PUERTO_S1: u16 = 19010;
const PUERTO_S2: u16 = 19011;
const PUERTO_S3: u16 = 19012;
const PUERTO_S4: u16 = 19013;
const PUERTO_S5: u16 = 19014;
const PUERTO_S6: u16 = 19015;
const PUERTO_S7: u16 = 19016;

/// Cuánto se espera, como máximo, a que el servidor del test empiece a escuchar.
const ESPERA_MAXIMA_SERVIDOR_MS: u64 = 3_000;
/// Pausa entre intentos de conexión mientras el servidor arranca.
const PAUSA_REINTENTO_CONEXION_MS: u64 = 10;
/// Cuánto espera un cliente de test una respuesta antes de dar el test por colgado.
const TIMEOUT_LECTURA_TEST_MS: u64 = 5_000;
/// Hilos simultáneos del test de concurrencia.
const CONEXIONES_SIMULTANEAS: usize = 6;

/// Convierte literales a la lista de argumentos que recibe el binario (con el nombre al frente).
fn argumentos(flags: &[&str]) -> Vec<String> {
    std::iter::once("mock_mail")
        .chain(flags.iter().copied())
        .map(String::from)
        .collect()
}

#[test]
fn c1_sin_flags_el_mock_no_simula_fallas() {
    let config = ConfiguracionMockMail::default();

    assert_eq!(config.latencia_ms, LATENCIA_MS_MAIL_DEFAULT);
    assert_eq!(config.latencia_ms, 0);
    assert!(!config.forzar_error);
    assert_eq!(config.fallar_primeros, 0);

    let desde_args = ConfiguracionMockMail::desde_argumentos(&argumentos(&[]));
    assert_eq!(desde_args.latencia_ms, 0);
    assert!(!desde_args.forzar_error);
    assert_eq!(desde_args.fallar_primeros, 0);
}

#[test]
fn c2_los_flags_de_falla_se_parsean() {
    let config = ConfiguracionMockMail::desde_argumentos(&argumentos(&[
        "--latencia-ms",
        "200",
        "--forzar-error",
        "--fallar-primeros",
        "3",
    ]));

    assert_eq!(config.latencia_ms, 200);
    assert!(config.forzar_error);
    assert_eq!(config.fallar_primeros, 3);
}

#[test]
fn c2_los_flags_nuevos_conviven_con_puerto_y_log() {
    let config = ConfiguracionMockMail::desde_argumentos(&argumentos(&[
        "--puerto",
        "9999",
        "--fallar-primeros",
        "2",
        "--log",
        "logs/otro.log",
    ]));

    assert_eq!(config.puerto, 9999);
    assert_eq!(config.ruta_log, "logs/otro.log");
    assert_eq!(config.fallar_primeros, 2);
    assert!(!config.forzar_error);
}

#[test]
fn c3_un_valor_numerico_invalido_se_ignora() {
    let config = ConfiguracionMockMail::desde_argumentos(&argumentos(&[
        "--latencia-ms",
        "mucho",
        "--fallar-primeros",
        "-4",
    ]));

    assert_eq!(config.latencia_ms, LATENCIA_MS_MAIL_DEFAULT);
    assert_eq!(config.fallar_primeros, 0);
}

#[test]
fn c3_un_flag_con_valor_sin_valor_se_ignora() {
    let config = ConfiguracionMockMail::desde_argumentos(&argumentos(&["--fallar-primeros"]));

    assert_eq!(config.fallar_primeros, 0);
}

/// Ruta de un log propio del test, en el directorio temporal y sin restos de corridas previas.
fn ruta_log_temporal(nombre: &str) -> String {
    let ruta = std::env::temp_dir().join(format!("tp_besteffort_mock_mail_{nombre}.log"));
    let _ = fs::remove_file(&ruta);
    ruta.to_string_lossy().into_owned()
}

/// Levanta un mock de mail en un hilo y espera hasta que acepte conexiones.
fn levantar_servidor(config: ConfiguracionMockMail) {
    let puerto = config.puerto;
    let servidor = ServidorMockMail::nuevo(config);
    thread::spawn(move || {
        let _ = servidor.iniciar();
    });
    let limite = Instant::now() + Duration::from_millis(ESPERA_MAXIMA_SERVIDOR_MS);
    while TcpStream::connect((HOST_LOCAL_LOOPBACK, puerto)).is_err() {
        assert!(Instant::now() < limite, "el mock no empezó a escuchar");
        thread::sleep(Duration::from_millis(PAUSA_REINTENTO_CONEXION_MS));
    }
}

/// Cliente de test: una conexión por la que se mandan líneas y se leen respuestas.
struct Cliente {
    escritor: TcpStream,
    lector: BufReader<TcpStream>,
}

impl Cliente {
    /// Se conecta al mock del puerto indicado, con un timeout de lectura.
    fn conectar(puerto: u16) -> Self {
        let stream = TcpStream::connect((HOST_LOCAL_LOOPBACK, puerto)).expect("conectar al mock");
        stream
            .set_read_timeout(Some(Duration::from_millis(TIMEOUT_LECTURA_TEST_MS)))
            .expect("timeout de lectura");
        Self {
            escritor: stream.try_clone().expect("clonar el stream"),
            lector: BufReader::new(stream),
        }
    }

    /// Manda una línea tal cual y devuelve la respuesta del mock.
    fn enviar_linea(&mut self, linea: &str) -> RespuestaMailJson {
        self.escritor
            .write_all(format!("{linea}\n").as_bytes())
            .expect("escribir la solicitud");
        let mut respuesta = String::new();
        self.lector
            .read_line(&mut respuesta)
            .expect("leer la respuesta");
        serde_json::from_str(respuesta.trim()).expect("respuesta JSON válida")
    }

    /// Manda un mail de prueba y devuelve la respuesta del mock.
    fn enviar_mail(&mut self) -> RespuestaMailJson {
        let solicitud = SolicitudMailJson::nuevo(
            "hincha@fiuba.ar",
            1,
            vec![10, 11],
            vec!["TK-1".into(), "TK-2".into()],
        );
        let linea = serde_json::to_string(&solicitud).expect("serializar");
        self.enviar_linea(&linea)
    }
}

#[test]
fn s1_sin_fallas_responde_enviado_y_registra_enviado() {
    let ruta = ruta_log_temporal("s1");
    levantar_servidor(ConfiguracionMockMail {
        puerto: PUERTO_S1,
        ruta_log: ruta.clone(),
        ..ConfiguracionMockMail::default()
    });

    let respuesta = Cliente::conectar(PUERTO_S1).enviar_mail();

    assert!(respuesta.enviado);
    let log = fs::read_to_string(&ruta).expect("el mock debería haber registrado el mail");
    assert!(log.contains("ESTADO: ENVIADO"), "log: {log}");
    assert!(log.contains("hincha@fiuba.ar"), "log: {log}");
}

#[test]
fn s2_forzar_error_responde_error_a_todas_las_solicitudes() {
    levantar_servidor(ConfiguracionMockMail {
        puerto: PUERTO_S2,
        ruta_log: ruta_log_temporal("s2"),
        forzar_error: true,
        ..ConfiguracionMockMail::default()
    });

    let mut cliente = Cliente::conectar(PUERTO_S2);
    for _ in 0..3 {
        let respuesta = cliente.enviar_mail();
        assert!(!respuesta.enviado);
        assert!(!respuesta.mensaje.is_empty());
    }
}

#[test]
fn s3_fallar_primeros_falla_las_iniciales_y_despues_funciona() {
    levantar_servidor(ConfiguracionMockMail {
        puerto: PUERTO_S3,
        ruta_log: ruta_log_temporal("s3"),
        fallar_primeros: 2,
        ..ConfiguracionMockMail::default()
    });

    let mut cliente = Cliente::conectar(PUERTO_S3);
    let resultados: Vec<bool> = (0..4).map(|_| cliente.enviar_mail().enviado).collect();

    assert_eq!(resultados, vec![false, false, true, true]);
}

#[test]
fn s4_el_contador_de_fallas_es_compartido_entre_conexiones() {
    levantar_servidor(ConfiguracionMockMail {
        puerto: PUERTO_S4,
        ruta_log: ruta_log_temporal("s4"),
        fallar_primeros: 3,
        ..ConfiguracionMockMail::default()
    });

    let barrera = Barrier::new(CONEXIONES_SIMULTANEAS);
    let resultados: Vec<bool> = thread::scope(|scope| {
        let hilos: Vec<_> = (0..CONEXIONES_SIMULTANEAS)
            .map(|_| {
                scope.spawn(|| {
                    let mut cliente = Cliente::conectar(PUERTO_S4);
                    barrera.wait();
                    cliente.enviar_mail().enviado
                })
            })
            .collect();
        hilos
            .into_iter()
            .map(|hilo| hilo.join().expect("el hilo no debería entrar en pánico"))
            .collect()
    });

    let enviados = resultados.iter().filter(|&&enviado| enviado).count();
    assert_eq!(enviados, 3, "resultados: {resultados:?}");
    assert_eq!(resultados.len() - enviados, 3, "resultados: {resultados:?}");
}

#[test]
fn s5_la_respuesta_tarda_al_menos_la_latencia_configurada() {
    const LATENCIA_MS: u64 = 150;
    levantar_servidor(ConfiguracionMockMail {
        puerto: PUERTO_S5,
        ruta_log: ruta_log_temporal("s5"),
        latencia_ms: LATENCIA_MS,
        ..ConfiguracionMockMail::default()
    });

    let mut cliente = Cliente::conectar(PUERTO_S5);
    let inicio = Instant::now();
    let respuesta = cliente.enviar_mail();

    assert!(respuesta.enviado);
    assert!(inicio.elapsed() >= Duration::from_millis(LATENCIA_MS));
}

#[test]
fn s6_un_json_invalido_responde_error_y_la_conexion_sigue_viva() {
    levantar_servidor(ConfiguracionMockMail {
        puerto: PUERTO_S6,
        ruta_log: ruta_log_temporal("s6"),
        ..ConfiguracionMockMail::default()
    });

    let mut cliente = Cliente::conectar(PUERTO_S6);
    let invalida = cliente.enviar_linea("esto no es json");
    assert!(!invalida.enviado);

    assert!(cliente.enviar_mail().enviado);
}

#[test]
fn s7_un_mail_fallido_queda_en_el_log_como_error() {
    let ruta = ruta_log_temporal("s7");
    levantar_servidor(ConfiguracionMockMail {
        puerto: PUERTO_S7,
        ruta_log: ruta.clone(),
        forzar_error: true,
        ..ConfiguracionMockMail::default()
    });

    let respuesta = Cliente::conectar(PUERTO_S7).enviar_mail();

    assert!(!respuesta.enviado);
    let log = fs::read_to_string(&ruta).expect("el mock debería haber registrado el intento");
    assert!(log.contains("ESTADO: ERROR"), "log: {log}");
    assert!(!log.contains("ESTADO: ENVIADO"), "log: {log}");
}
