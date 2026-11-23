//! Pruebas de que la sesión mide el tiempo en milisegundos Unix y no desde su creación.

mod falsos;

use falsos::motor_espia::MotorEspia;
use std::sync::Arc;
use std::thread;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tp_besteffort::dominio::{Evento, MotorReserva};
use tp_besteffort::protocolo::{ReservarRequestJson, SolicitudCliente, SugerirRequestJson};
use tp_besteffort::red::SesionCliente;

const EVENTO: u32 = 1;
const CLIENTE: u32 = 7;
const PAUSA: Duration = Duration::from_millis(30);

/// Milisegundos desde la época Unix, medidos por el propio test.
fn unix_ms() -> u64 {
    let desde_epoca = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("el reloj no está antes de 1970");
    u64::try_from(desde_epoca.as_millis()).expect("entra en u64")
}

fn espia() -> Arc<MotorEspia> {
    let evento = Evento::nuevo(EVENTO, "Partido de prueba", 2, 5).expect("grilla válida");
    MotorEspia::con_evento(evento)
}

fn sesion_sobre(espia: &Arc<MotorEspia>) -> SesionCliente {
    SesionCliente::nuevo(Arc::clone(espia) as Arc<dyn MotorReserva>)
}

fn sugerir(sesion: &SesionCliente) {
    sesion.procesar_solicitud(SolicitudCliente::SugerirAsientos(
        SugerirRequestJson::nuevo(EVENTO, 2),
    ));
}

fn reservar(sesion: &SesionCliente) {
    sesion.procesar_solicitud(SolicitudCliente::ReservarAsientos(
        ReservarRequestJson::nuevo(EVENTO, vec![1, 2], CLIENTE),
    ));
}

#[test]
fn sugerir_usa_un_instante_unix_en_milisegundos() {
    let espia = espia();
    let sesion = sesion_sobre(&espia);

    let antes = unix_ms();
    sugerir(&sesion);
    let despues = unix_ms();

    let instantes = espia.instantes();
    assert_eq!(instantes.len(), 1);
    assert!(
        (antes..=despues).contains(&instantes[0]),
        "ahora = {} debería estar entre {antes} y {despues}",
        instantes[0]
    );
}

#[test]
fn reservar_usa_un_instante_unix_en_milisegundos() {
    let espia = espia();
    let sesion = sesion_sobre(&espia);

    let antes = unix_ms();
    reservar(&sesion);
    let despues = unix_ms();

    // La compra reserva y no pide ninguna otra operación con `ahora`.
    let instantes = espia.instantes();
    assert_eq!(instantes.len(), 1);
    assert!(
        (antes..=despues).contains(&instantes[0]),
        "ahora = {} debería estar entre {antes} y {despues}",
        instantes[0]
    );
}

#[test]
fn el_instante_no_depende_de_cuando_se_creo_la_sesion() {
    let espia = espia();
    let sesion = sesion_sobre(&espia);
    thread::sleep(PAUSA);

    let antes = unix_ms();
    sugerir(&sesion);
    let despues = unix_ms();

    // Con un reloj medido desde la creación, esto daría unos 30 ms y no un instante Unix.
    let instantes = espia.instantes();
    assert!((antes..=despues).contains(&instantes[0]));
}

#[test]
fn dos_sesiones_comparten_el_mismo_origen_de_tiempo() {
    let espia_a = espia();
    let sesion_a = sesion_sobre(&espia_a);
    thread::sleep(PAUSA);
    let espia_b = espia();
    let sesion_b = sesion_sobre(&espia_b);

    sugerir(&sesion_a);
    sugerir(&sesion_b);

    let a = espia_a.instantes()[0];
    let b = espia_b.instantes()[0];
    // Con relojes relativos, A mediría unos 30 ms más que B, y los dos serían minúsculos.
    assert!(
        a > 1_000_000_000_000 && b > 1_000_000_000_000,
        "a = {a}, b = {b}"
    );
    assert!(a.abs_diff(b) < 1_000, "a = {a}, b = {b}");
}
