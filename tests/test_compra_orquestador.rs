//! Pruebas del orquestador de compra con un gestor de pagos falso.

mod falsos;

use falsos::gestor_pagos_falso::GestorPagosFalso;
use std::sync::{Arc, Barrier};
use std::thread;
use tp_besteffort::compra::{OrquestadorCompra, ResultadoCobro, ResultadoCompra, SolicitudCompra};
use tp_besteffort::concurrencia::{MotorDesacoplado, MotorMpsc, MotorMutex};
use tp_besteffort::constantes::TTL_RESERVA_MS_DEFAULT;
use tp_besteffort::dominio::{ErrorReserva, Evento, MotorReserva};
use tp_besteffort::protocolo::solicitud_pago_json::SolicitudPagoJson;

const EVENTO: u32 = 1;
const CLIENTE: u32 = 7;
const MONTO: u64 = 5000;
const AHORA: u64 = 0;

fn evento() -> Evento {
    Evento::nuevo(EVENTO, "Partido de prueba", 2, 5).expect("grilla válida")
}

fn motor_mutex() -> Arc<dyn MotorReserva> {
    Arc::new(MotorMutex::nuevo(vec![evento()]))
}

fn motor_mpsc() -> Arc<dyn MotorReserva> {
    Arc::new(MotorMpsc::nuevo(vec![evento()]))
}

fn motor_desacoplado() -> Arc<dyn MotorReserva> {
    Arc::new(MotorDesacoplado::nuevo(vec![evento()]))
}

fn solicitud(pedido: u64, asientos: &[u32]) -> SolicitudCompra {
    SolicitudCompra::nuevo(pedido, EVENTO, asientos.to_vec(), CLIENTE, MONTO)
}

fn aprobado() -> ResultadoCobro {
    ResultadoCobro::Aprobado
}

fn rechazado() -> ResultadoCobro {
    ResultadoCobro::Rechazado {
        motivo: "Fondos insuficientes".to_owned(),
    }
}

fn incierto() -> ResultadoCobro {
    ResultadoCobro::Incierto {
        motivo: "El procesador no respondió".to_owned(),
    }
}

/// Arma un orquestador sobre `motor` y devuelve también el gestor falso para inspeccionarlo.
fn armar(
    motor: &Arc<dyn MotorReserva>,
    gestor: GestorPagosFalso,
) -> (OrquestadorCompra, Arc<GestorPagosFalso>) {
    let gestor = Arc::new(gestor);
    let orquestador = OrquestadorCompra::nuevo(Arc::clone(motor), Arc::clone(&gestor) as _);
    (orquestador, gestor)
}

#[test]
fn la_transaccion_se_deriva_del_evento_y_del_pedido() {
    assert_eq!(solicitud(9, &[1]).transaccion_id(), "TX-1-P9");
}

#[test]
fn pago_aprobado_confirma_y_devuelve_los_tickets() {
    let motor = motor_mutex();
    let (orquestador, gestor) = armar(&motor, GestorPagosFalso::nuevo(aprobado()));

    let resultado = orquestador.comprar(&solicitud(1, &[1, 2]), AHORA);

    let Ok(ResultadoCompra::Confirmada { pedido, tickets }) = resultado else {
        panic!("se esperaba una compra confirmada, no {resultado:?}");
    };
    assert_eq!(pedido, 1);
    assert_eq!(tickets.len(), 2);
    assert_eq!(
        gestor.cobros_recibidos(),
        vec![SolicitudPagoJson::nuevo("TX-1-P1", CLIENTE, EVENTO, MONTO)]
    );
    // Los tickets emitidos sirven en el molinete, una sola vez.
    assert_eq!(
        motor.validar_ingreso(EVENTO, &tickets[0].ticket_id, 1),
        Ok(true)
    );
    assert_eq!(
        motor.validar_ingreso(EVENTO, &tickets[0].ticket_id, 1),
        Ok(false)
    );
}

#[test]
fn pago_rechazado_libera_los_asientos() {
    let motor = motor_mutex();
    let (orquestador, _) = armar(&motor, GestorPagosFalso::nuevo(rechazado()));

    let resultado = orquestador.comprar(&solicitud(1, &[1, 2]), AHORA);

    assert_eq!(
        resultado,
        Ok(ResultadoCompra::Rechazada {
            motivo: "Fondos insuficientes".to_owned()
        })
    );
    // Los asientos volvieron a estar libres: otro pedido puede reservarlos.
    assert!(motor.reservar_asientos(EVENTO, &[1, 2], 2, AHORA).is_ok());
}

#[test]
fn si_la_reserva_falla_no_se_cobra() {
    let motor = motor_mutex();
    let (primero, _) = armar(&motor, GestorPagosFalso::nuevo(aprobado()));
    primero
        .comprar(&solicitud(1, &[1, 2]), AHORA)
        .expect("la primera compra se reserva");
    let (segundo, gestor) = armar(&motor, GestorPagosFalso::nuevo(aprobado()));

    let resultado = segundo.comprar(&solicitud(2, &[2, 3]), AHORA);

    assert_eq!(resultado, Err(ErrorReserva::AsientoNoDisponible(2)));
    assert!(gestor.cobros_recibidos().is_empty());
}

#[test]
fn pago_incierto_deja_la_reserva_retenida() {
    let motor = motor_mutex();
    let (orquestador, _) = armar(&motor, GestorPagosFalso::nuevo(incierto()));

    let resultado = orquestador.comprar(&solicitud(1, &[1, 2]), AHORA);

    assert_eq!(
        resultado,
        Ok(ResultadoCompra::PagoIncierto {
            pedido: 1,
            motivo: "El procesador no respondió".to_owned()
        })
    );
    // No se liberó: otro pedido no puede tomar los asientos...
    assert_eq!(
        motor.reservar_asientos(EVENTO, &[1, 2], 2, AHORA),
        Err(ErrorReserva::AsientoNoDisponible(1))
    );
    // ...y tampoco se vendió: no hay ticket para entrar.
    assert_eq!(motor.validar_ingreso(EVENTO, "EV1-S1-P1", 1), Ok(false));
}

#[test]
fn repetir_un_pedido_ya_vendido_no_cobra_de_nuevo() {
    let motor = motor_mutex();
    let (orquestador, gestor) = armar(&motor, GestorPagosFalso::nuevo(aprobado()));
    orquestador
        .comprar(&solicitud(1, &[1, 2]), AHORA)
        .expect("la primera compra se confirma");

    let repetida = orquestador.comprar(&solicitud(1, &[1, 2]), AHORA);

    assert_eq!(repetida, Err(ErrorReserva::AsientoNoDisponible(1)));
    assert_eq!(gestor.cobros_recibidos().len(), 1);
}

#[test]
fn cobro_aprobado_con_la_reserva_perdida_informa_confirmacion_fallida() {
    let motor = motor_mutex();
    // Mientras el cobro está en curso pasa más tiempo que el TTL y otro comprador
    // toma los mismos asientos: la reserva del pedido 1 se pierde.
    let otro_comprador = Arc::clone(&motor);
    let gestor = GestorPagosFalso::con_efecto(aprobado(), move || {
        let _ = otro_comprador.reservar_asientos(EVENTO, &[1, 2], 2, TTL_RESERVA_MS_DEFAULT + 1);
    });
    let (orquestador, _) = armar(&motor, gestor);

    let resultado = orquestador.comprar(&solicitud(1, &[1, 2]), AHORA);

    assert!(
        matches!(
            resultado,
            Ok(ResultadoCompra::ConfirmacionFallida { pedido: 1, .. })
        ),
        "se esperaba ConfirmacionFallida, no {resultado:?}"
    );
}

/// Muchos compradores quieren los mismos asientos a la vez: se cobra una sola vez.
fn compradores_concurrentes_cobran_una_sola_vez(motor: Arc<dyn MotorReserva>) {
    const COMPRADORES: u64 = 8;
    let (orquestador, gestor) = armar(&motor, GestorPagosFalso::nuevo(aprobado()));
    let largada = Barrier::new(COMPRADORES as usize);

    let resultados: Vec<_> = thread::scope(|alcance| {
        let hilos: Vec<_> = (1..=COMPRADORES)
            .map(|pedido| {
                let (orquestador, largada) = (&orquestador, &largada);
                alcance.spawn(move || {
                    largada.wait();
                    orquestador.comprar(&solicitud(pedido, &[1, 2]), AHORA)
                })
            })
            .collect();
        hilos
            .into_iter()
            .map(|hilo| hilo.join().expect("el comprador no entró en pánico"))
            .collect()
    });

    let confirmadas = resultados
        .iter()
        .filter(|resultado| matches!(resultado, Ok(ResultadoCompra::Confirmada { .. })))
        .count();
    let sin_lugar = resultados
        .iter()
        .filter(|resultado| matches!(resultado, Err(ErrorReserva::AsientoNoDisponible(_))))
        .count();
    assert_eq!(confirmadas, 1);
    assert_eq!(sin_lugar, COMPRADORES as usize - 1);
    assert_eq!(gestor.cobros_recibidos().len(), 1);
}

#[test]
fn compradores_concurrentes_cobran_una_sola_vez_con_mutex() {
    compradores_concurrentes_cobran_una_sola_vez(motor_mutex());
}

#[test]
fn compradores_concurrentes_cobran_una_sola_vez_con_mpsc() {
    compradores_concurrentes_cobran_una_sola_vez(motor_mpsc());
}

#[test]
fn compradores_concurrentes_cobran_una_sola_vez_con_desacoplado() {
    compradores_concurrentes_cobran_una_sola_vez(motor_desacoplado());
}
