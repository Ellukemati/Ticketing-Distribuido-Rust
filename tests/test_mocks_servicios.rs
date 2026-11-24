//! Pruebas funcionales de los mocks de Pagos y Mail sobre sockets TCP.

use std::io::{BufRead, BufReader, Write};
use std::net::TcpStream;
use std::thread;
use std::time::Duration;
use tp_besteffort::constantes::HOST_LOCAL_LOOPBACK;
use tp_besteffort::mocks::{
    ConfiguracionMockMail, ConfiguracionMockPagos, ServidorMockMail, ServidorMockPagos,
};
use tp_besteffort::protocolo::{
    EstadoPago, RespuestaMailJson, RespuestaPagoJson, SolicitudMailJson, SolicitudPagoJson,
};

const PUERTO_TEST_PAGOS_NORMAL: u16 = 19001;
const PUERTO_TEST_MAIL: u16 = 19002;
const PUERTO_TEST_PAGOS_RECHAZO: u16 = 19003;
const PUERTO_TEST_PAGOS_ERROR: u16 = 19004;

const LATENCIA_TEST_MS: u64 = 5;
const MONTO_TEST_PAGO: u64 = 15000;
const CLIENTE_TEST_ID: u32 = 10;
const EVENTO_TEST_ID: u32 = 1;
const RETARDO_INICIO_SERVIDOR_MS: u64 = 50;

#[test]
fn test_mock_pagos_flujo_determinista_e_idempotencia() {
    let config = ConfiguracionMockPagos {
        puerto: PUERTO_TEST_PAGOS_NORMAL,
        latencia_ms: LATENCIA_TEST_MS,
        forzar_rechazo: false,
        forzar_error: false,
        ruta_log: String::from("logs/test_pagos.jsonl"),
    };

    let servidor = ServidorMockPagos::nuevo(config);
    thread::spawn(move || {
        let _ = servidor.iniciar();
    });

    thread::sleep(Duration::from_millis(RETARDO_INICIO_SERVIDOR_MS));

    let direccion = format!("{}:{}", HOST_LOCAL_LOOPBACK, PUERTO_TEST_PAGOS_NORMAL);
    let stream = TcpStream::connect(direccion).expect("Conectar a mock pagos");
    let mut stream_writer = stream.try_clone().unwrap();
    let mut reader = BufReader::new(stream);

    // 1. Cobro legítimo exitoso
    let req_ok =
        SolicitudPagoJson::nuevo("TX-1001", CLIENTE_TEST_ID, EVENTO_TEST_ID, MONTO_TEST_PAGO);
    let mut req_str = serde_json::to_string(&req_ok).unwrap();
    req_str.push('\n');
    stream_writer.write_all(req_str.as_bytes()).unwrap();

    let mut resp_str = String::new();
    reader.read_line(&mut resp_str).unwrap();
    let resp: RespuestaPagoJson = serde_json::from_str(resp_str.trim()).unwrap();
    assert_eq!(resp.transaccion_id, "TX-1001");
    assert_eq!(resp.estado, EstadoPago::Aprobado);
    assert!(!resp.fue_reintento_idempotente);

    // 2. Reintento con idéntica transacción -> Cache de Idempotencia
    stream_writer.write_all(req_str.as_bytes()).unwrap();
    resp_str.clear();
    reader.read_line(&mut resp_str).unwrap();
    let resp_reintento: RespuestaPagoJson = serde_json::from_str(resp_str.trim()).unwrap();
    assert_eq!(resp_reintento.transaccion_id, "TX-1001");
    assert_eq!(resp_reintento.estado, EstadoPago::Aprobado);
    assert!(resp_reintento.fue_reintento_idempotente);

    // 3. Consulta de solo lectura sobre transacción inexistente: devuelve Rechazado sin cobrar ni cachear.
    let req_consulta_nueva = SolicitudPagoJson::consulta(
        "TX-INEXISTENTE",
        CLIENTE_TEST_ID,
        EVENTO_TEST_ID,
        MONTO_TEST_PAGO,
    );
    let mut consulta_str = serde_json::to_string(&req_consulta_nueva).unwrap();
    consulta_str.push('\n');
    stream_writer.write_all(consulta_str.as_bytes()).unwrap();
    resp_str.clear();
    reader.read_line(&mut resp_str).unwrap();
    let resp_consulta: RespuestaPagoJson = serde_json::from_str(resp_str.trim()).unwrap();
    assert_eq!(resp_consulta.estado, EstadoPago::Rechazado);
    assert!(!resp_consulta.fue_reintento_idempotente);

    // Como la consulta no cacheó nada, un cobro real posterior con el mismo ID se aprueba normalmente.
    let req_real_luego = SolicitudPagoJson::nuevo(
        "TX-INEXISTENTE",
        CLIENTE_TEST_ID,
        EVENTO_TEST_ID,
        MONTO_TEST_PAGO,
    );
    let mut real_str = serde_json::to_string(&req_real_luego).unwrap();
    real_str.push('\n');
    stream_writer.write_all(real_str.as_bytes()).unwrap();
    resp_str.clear();
    reader.read_line(&mut resp_str).unwrap();
    let resp_real: RespuestaPagoJson = serde_json::from_str(resp_str.trim()).unwrap();
    assert_eq!(resp_real.estado, EstadoPago::Aprobado);
    assert!(!resp_real.fue_reintento_idempotente);
}

#[test]
fn test_mock_pagos_flag_forzar_rechazo() {
    let config = ConfiguracionMockPagos {
        puerto: PUERTO_TEST_PAGOS_RECHAZO,
        latencia_ms: LATENCIA_TEST_MS,
        forzar_rechazo: true,
        forzar_error: false,
        ruta_log: String::from("logs/test_pagos_rechazo.jsonl"),
    };

    let servidor = ServidorMockPagos::nuevo(config);
    thread::spawn(move || {
        let _ = servidor.iniciar();
    });

    thread::sleep(Duration::from_millis(RETARDO_INICIO_SERVIDOR_MS));

    let direccion = format!("{}:{}", HOST_LOCAL_LOOPBACK, PUERTO_TEST_PAGOS_RECHAZO);
    let stream = TcpStream::connect(direccion).expect("Conectar a mock pagos");
    let mut stream_writer = stream.try_clone().unwrap();
    let mut reader = BufReader::new(stream);

    let req = SolicitudPagoJson::nuevo(
        "TX-RECHAZO-1",
        CLIENTE_TEST_ID,
        EVENTO_TEST_ID,
        MONTO_TEST_PAGO,
    );
    let mut req_str = serde_json::to_string(&req).unwrap();
    req_str.push('\n');
    stream_writer.write_all(req_str.as_bytes()).unwrap();

    let mut resp_str = String::new();
    reader.read_line(&mut resp_str).unwrap();
    let resp: RespuestaPagoJson = serde_json::from_str(resp_str.trim()).unwrap();
    assert_eq!(resp.transaccion_id, "TX-RECHAZO-1");
    assert_eq!(resp.estado, EstadoPago::Rechazado);
    assert!(resp.mensaje.contains("Fondos insuficientes"));
}

#[test]
fn test_mock_pagos_flag_forzar_error() {
    let config = ConfiguracionMockPagos {
        puerto: PUERTO_TEST_PAGOS_ERROR,
        latencia_ms: LATENCIA_TEST_MS,
        forzar_rechazo: false,
        forzar_error: true,
        ruta_log: String::from("logs/test_pagos_error.jsonl"),
    };

    let servidor = ServidorMockPagos::nuevo(config);
    thread::spawn(move || {
        let _ = servidor.iniciar();
    });

    thread::sleep(Duration::from_millis(RETARDO_INICIO_SERVIDOR_MS));

    let direccion = format!("{}:{}", HOST_LOCAL_LOOPBACK, PUERTO_TEST_PAGOS_ERROR);
    let stream = TcpStream::connect(direccion).expect("Conectar a mock pagos");
    let mut stream_writer = stream.try_clone().unwrap();
    let mut reader = BufReader::new(stream);

    let req = SolicitudPagoJson::nuevo(
        "TX-ERROR-1",
        CLIENTE_TEST_ID,
        EVENTO_TEST_ID,
        MONTO_TEST_PAGO,
    );
    let mut req_str = serde_json::to_string(&req).unwrap();
    req_str.push('\n');
    stream_writer.write_all(req_str.as_bytes()).unwrap();

    let mut resp_str = String::new();
    reader.read_line(&mut resp_str).unwrap();
    let resp: RespuestaPagoJson = serde_json::from_str(resp_str.trim()).unwrap();
    assert_eq!(resp.transaccion_id, "TX-ERROR-1");
    assert_eq!(resp.estado, EstadoPago::ErrorServicio);
}

#[test]
fn test_mock_mail_comunicacion_tcp() {
    let config = ConfiguracionMockMail {
        puerto: PUERTO_TEST_MAIL,
        ruta_log: String::from("logs/test_mails.log"),
        ..ConfiguracionMockMail::default()
    };

    let servidor = ServidorMockMail::nuevo(config);
    thread::spawn(move || {
        let _ = servidor.iniciar();
    });

    thread::sleep(Duration::from_millis(RETARDO_INICIO_SERVIDOR_MS));

    let direccion = format!("{}:{}", HOST_LOCAL_LOOPBACK, PUERTO_TEST_MAIL);
    let stream = TcpStream::connect(direccion).expect("Conectar a mock mail");
    let mut stream_writer = stream.try_clone().unwrap();
    let mut reader = BufReader::new(stream);

    let req = SolicitudMailJson::nuevo(
        "hincha@fiuba.ar",
        EVENTO_TEST_ID,
        vec![10, 11],
        vec!["TK-1".into(), "TK-2".into()],
    );
    let mut req_str = serde_json::to_string(&req).unwrap();
    req_str.push('\n');

    stream_writer.write_all(req_str.as_bytes()).unwrap();
    let mut resp_str = String::new();
    reader.read_line(&mut resp_str).unwrap();

    let resp: RespuestaMailJson = serde_json::from_str(resp_str.trim()).unwrap();
    assert!(resp.enviado);
}
