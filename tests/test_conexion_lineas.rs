//! Pruebas de las funciones compartidas para hablar con un servicio por TCP, una línea JSON a la vez.

mod falsos;

use falsos::procesador_falso::{direccion_sin_procesador, ProcesadorFalso};
use std::time::{Duration, Instant};
use tp_besteffort::compra::conexion_lineas::{abrir, enviar_json, leer_json};
use tp_besteffort::constantes::MAX_BYTES_LINEA_SOLICITUD;
use tp_besteffort::protocolo::{RespuestaMailJson, SolicitudMailJson};

const TIMEOUT: Duration = Duration::from_millis(300);
const SERVICIO: &str = "servicio de prueba";

fn solicitud() -> SolicitudMailJson {
    SolicitudMailJson::nuevo("hincha@fiuba.ar", 1, vec![10], vec!["EV1-S10-P1".into()])
}

fn linea(respuesta: &RespuestaMailJson) -> String {
    serde_json::to_string(respuesta).expect("la respuesta se serializa")
}

#[test]
fn abrir_se_conecta_a_un_servidor_que_escucha() {
    let servidor = ProcesadorFalso::en_silencio(Duration::from_millis(50));
    let mut conexion = abrir(servidor.direccion(), TIMEOUT, SERVICIO).expect("conecta");

    // El procesador falso espera una línea antes de actuar: se la manda para que termine.
    enviar_json(&mut conexion, &solicitud(), SERVICIO).expect("envía");
    servidor.solicitud_recibida();
}

#[test]
fn abrir_sin_servidor_falla_y_nombra_al_servicio() {
    let error = abrir(&direccion_sin_procesador(), TIMEOUT, SERVICIO).expect_err("nadie escucha");

    assert!(error.contains(SERVICIO), "error: {error}");
}

#[test]
fn abrir_con_una_direccion_invalida_falla_y_nombra_al_servicio() {
    let error = abrir("esto no es una direccion", TIMEOUT, SERVICIO).expect_err("inválida");

    assert!(error.contains(SERVICIO), "error: {error}");
}

#[test]
fn enviar_json_manda_una_sola_linea_terminada_en_salto() {
    let servidor = ProcesadorFalso::respondiendo(linea(&RespuestaMailJson::exitoso()));
    let mut conexion = abrir(servidor.direccion(), TIMEOUT, SERVICIO).expect("conecta");

    enviar_json(&mut conexion, &solicitud(), SERVICIO).expect("envía");

    let recibida = servidor.solicitud_recibida();
    assert!(recibida.ends_with('\n'), "recibida: {recibida:?}");
    assert_eq!(recibida.matches('\n').count(), 1);
    assert_eq!(
        serde_json::from_str::<SolicitudMailJson>(&recibida).expect("JSON"),
        solicitud()
    );
}

#[test]
fn leer_json_interpreta_una_respuesta_valida() {
    let servidor = ProcesadorFalso::respondiendo(linea(&RespuestaMailJson::exitoso()));
    let mut conexion = abrir(servidor.direccion(), TIMEOUT, SERVICIO).expect("conecta");
    enviar_json(&mut conexion, &solicitud(), SERVICIO).expect("envía");

    let respuesta: RespuestaMailJson = leer_json(&conexion, SERVICIO).expect("respuesta legible");

    assert_eq!(respuesta, RespuestaMailJson::exitoso());
}

#[test]
fn leer_json_falla_si_el_servidor_corta_sin_responder() {
    let servidor = ProcesadorFalso::que_corta();
    let mut conexion = abrir(servidor.direccion(), TIMEOUT, SERVICIO).expect("conecta");
    enviar_json(&mut conexion, &solicitud(), SERVICIO).expect("envía");

    let error = leer_json::<RespuestaMailJson>(&conexion, SERVICIO).expect_err("cortó");

    assert!(error.contains(SERVICIO), "error: {error}");
}

#[test]
fn leer_json_falla_con_una_respuesta_ilegible() {
    let servidor = ProcesadorFalso::respondiendo(String::from("esto no es json"));
    let mut conexion = abrir(servidor.direccion(), TIMEOUT, SERVICIO).expect("conecta");
    enviar_json(&mut conexion, &solicitud(), SERVICIO).expect("envía");

    let error = leer_json::<RespuestaMailJson>(&conexion, SERVICIO).expect_err("ilegible");

    assert!(error.contains(SERVICIO), "error: {error}");
}

#[test]
fn leer_json_falla_dentro_del_timeout_si_el_servidor_no_responde() {
    let servidor = ProcesadorFalso::en_silencio(Duration::from_secs(2));
    let mut conexion = abrir(servidor.direccion(), TIMEOUT, SERVICIO).expect("conecta");
    enviar_json(&mut conexion, &solicitud(), SERVICIO).expect("envía");
    let inicio = Instant::now();

    let error = leer_json::<RespuestaMailJson>(&conexion, SERVICIO).expect_err("silencio");

    assert!(error.contains(SERVICIO), "error: {error}");
    assert!(
        inicio.elapsed() < Duration::from_secs(1),
        "tardó {:?}",
        inicio.elapsed()
    );
}

#[test]
fn leer_json_no_acepta_una_linea_mas_larga_que_el_maximo() {
    let demasiado_larga = "a".repeat(MAX_BYTES_LINEA_SOLICITUD + 1000);
    let servidor = ProcesadorFalso::respondiendo(demasiado_larga);
    let mut conexion = abrir(servidor.direccion(), TIMEOUT, SERVICIO).expect("conecta");
    enviar_json(&mut conexion, &solicitud(), SERVICIO).expect("envía");

    let resultado = leer_json::<RespuestaMailJson>(&conexion, SERVICIO);

    assert!(resultado.is_err());
}
