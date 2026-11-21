//! Pruebas del gestor de pagos TCP contra un procesador falso.

mod falsos;

use falsos::procesador_falso::{direccion_sin_procesador, ProcesadorFalso};
use std::time::{Duration, Instant};
use tp_besteffort::compra::{GestorPagos, GestorPagosTcp, ResultadoCobro};
use tp_besteffort::protocolo::respuesta_pago_json::RespuestaPagoJson;
use tp_besteffort::protocolo::solicitud_pago_json::SolicitudPagoJson;

const TIMEOUT: Duration = Duration::from_millis(300);

fn cobro() -> SolicitudPagoJson {
    SolicitudPagoJson::nuevo("TX-1-P1", 7, 1, 5000)
}

fn linea(respuesta: &RespuestaPagoJson) -> String {
    serde_json::to_string(respuesta).expect("la respuesta se serializa")
}

fn gestor(direccion: &str) -> GestorPagosTcp {
    GestorPagosTcp::nuevo(direccion, TIMEOUT)
}

fn es_incierto(resultado: &ResultadoCobro) -> bool {
    matches!(resultado, ResultadoCobro::Incierto { .. })
}

#[test]
fn aprobado_se_traduce_y_el_procesador_recibe_el_cobro() {
    let procesador =
        ProcesadorFalso::respondiendo(linea(&RespuestaPagoJson::aprobada("TX-1-P1", false)));

    let resultado = gestor(procesador.direccion()).cobrar(&cobro());

    assert_eq!(resultado, ResultadoCobro::Aprobado);
    let recibida = procesador.solicitud_recibida();
    assert_eq!(
        serde_json::from_str::<SolicitudPagoJson>(&recibida).expect("JSON de cobro"),
        cobro()
    );
}

#[test]
fn rechazado_conserva_el_motivo() {
    let procesador = ProcesadorFalso::respondiendo(linea(&RespuestaPagoJson::rechazada(
        "TX-1-P1",
        "Fondos insuficientes",
    )));

    let resultado = gestor(procesador.direccion()).cobrar(&cobro());

    assert_eq!(
        resultado,
        ResultadoCobro::Rechazado {
            motivo: "Fondos insuficientes".to_owned()
        }
    );
}

#[test]
fn error_de_servicio_es_incierto() {
    let procesador =
        ProcesadorFalso::respondiendo(linea(&RespuestaPagoJson::error_servicio("TX-1-P1")));

    assert!(es_incierto(
        &gestor(procesador.direccion()).cobrar(&cobro())
    ));
}

#[test]
fn si_el_procesador_no_responde_es_incierto_dentro_del_timeout() {
    let procesador = ProcesadorFalso::en_silencio(Duration::from_secs(2));
    let inicio = Instant::now();

    let resultado = gestor(procesador.direccion()).cobrar(&cobro());

    assert!(es_incierto(&resultado));
    assert!(
        inicio.elapsed() < Duration::from_secs(1),
        "el gestor esperó más que el timeout: {:?}",
        inicio.elapsed()
    );
}

#[test]
fn si_el_procesador_corta_la_conexion_es_incierto() {
    let procesador = ProcesadorFalso::que_corta();

    assert!(es_incierto(
        &gestor(procesador.direccion()).cobrar(&cobro())
    ));
}

#[test]
fn si_no_hay_procesador_es_incierto() {
    assert!(es_incierto(
        &gestor(&direccion_sin_procesador()).cobrar(&cobro())
    ));
}

#[test]
fn una_respuesta_ilegible_es_incierta() {
    let procesador = ProcesadorFalso::respondiendo("esto no es json".to_owned());

    assert!(es_incierto(
        &gestor(procesador.direccion()).cobrar(&cobro())
    ));
}

#[test]
fn una_respuesta_de_otra_transaccion_es_incierta() {
    let procesador =
        ProcesadorFalso::respondiendo(linea(&RespuestaPagoJson::aprobada("TX-9-P9", false)));

    assert!(es_incierto(
        &gestor(procesador.direccion()).cobrar(&cobro())
    ));
}
