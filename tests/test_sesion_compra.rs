//! Pruebas de la sesión de cliente cuando las compras se cobran.

mod falsos;

use falsos::gestor_pagos_falso::GestorPagosFalso;
use std::sync::Arc;
use tp_besteffort::compra::ResultadoCobro;
use tp_besteffort::concurrencia::MotorMutex;
use tp_besteffort::constantes::PRECIO_ASIENTO_DEFAULT;
use tp_besteffort::dominio::{Evento, MotorReserva};
use tp_besteffort::protocolo::{
    ReservarRequestJson, ReservarResponseJson, RespuestaServidor, SolicitudCliente,
    SolicitudPagoJson,
};
use tp_besteffort::red::SesionCliente;

const EVENTO: u32 = 1;
const CLIENTE: u32 = 42;

/// Arma una sesión que cobra con un gestor falso y devuelve el gestor para inspeccionarlo.
fn sesion_con(respuesta: ResultadoCobro) -> (SesionCliente, Arc<GestorPagosFalso>) {
    let evento = Evento::nuevo(EVENTO, "Partido de prueba", 2, 5).expect("grilla válida");
    let motor: Arc<dyn MotorReserva> = Arc::new(MotorMutex::nuevo(vec![evento]));
    let gestor = Arc::new(GestorPagosFalso::nuevo(respuesta));
    let sesion = SesionCliente::nuevo(motor).con_pagos(Arc::clone(&gestor) as _);
    (sesion, gestor)
}

/// Pide la compra de `asientos` y devuelve la respuesta de reserva.
fn comprar(sesion: &SesionCliente, asientos: &[u32]) -> ReservarResponseJson {
    let solicitud = ReservarRequestJson::nuevo(EVENTO, asientos.to_vec(), CLIENTE);
    match sesion.procesar_solicitud(SolicitudCliente::ReservarAsientos(solicitud)) {
        RespuestaServidor::ResultadoReserva(respuesta) => respuesta,
        otra => panic!("se esperaba un resultado de reserva, no {otra:?}"),
    }
}

#[test]
fn compra_aprobada_cobra_el_monto_y_devuelve_los_tickets() {
    let (sesion, gestor) = sesion_con(ResultadoCobro::Aprobado);

    let respuesta = comprar(&sesion, &[1, 2]);

    assert!(respuesta.exito);
    assert_eq!(respuesta.transaccion_id, "TX-1-P1");
    assert_eq!(respuesta.tickets_ids.len(), 2);
    assert_eq!(
        gestor.cobros_recibidos(),
        vec![SolicitudPagoJson::nuevo(
            "TX-1-P1",
            CLIENTE,
            EVENTO,
            2 * PRECIO_ASIENTO_DEFAULT
        )]
    );
}

#[test]
fn pago_rechazado_falla_y_libera_los_asientos() {
    let (sesion, gestor) = sesion_con(ResultadoCobro::Rechazado {
        motivo: "Fondos insuficientes".to_owned(),
    });

    let primera = comprar(&sesion, &[1, 2]);
    let segunda = comprar(&sesion, &[1, 2]);

    assert!(!primera.exito);
    assert!(primera.mensaje_error.contains("Pago rechazado"));
    // El segundo intento llega hasta el cobro: los asientos habían quedado libres.
    assert!(segunda.mensaje_error.contains("Pago rechazado"));
    assert_eq!(gestor.cobros_recibidos().len(), 2);
}

#[test]
fn pago_incierto_deja_los_asientos_retenidos() {
    let (sesion, gestor) = sesion_con(ResultadoCobro::Incierto {
        motivo: "El procesador no respondió".to_owned(),
    });

    let primera = comprar(&sesion, &[1, 2]);
    let segunda = comprar(&sesion, &[1, 2]);

    assert!(!primera.exito);
    assert!(primera.mensaje_error.contains("pendiente"));
    // El segundo intento ni siquiera llega al cobro: los asientos siguen reservados.
    assert!(segunda.mensaje_error.contains("ya no se encuentra libre"));
    assert_eq!(gestor.cobros_recibidos().len(), 1);
}
