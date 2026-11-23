//! Pruebas de que el orquestador anota en el registro cada cobro y cada venta, y solo ellos.

mod falsos;

use falsos::gestor_pagos_falso::GestorPagosFalso;
use falsos::registro_compras_falso::{Aviso, RegistroComprasFalso};
use std::sync::Arc;
use tp_besteffort::compra::{OrquestadorCompra, ResultadoCobro, ResultadoCompra, SolicitudCompra};
use tp_besteffort::concurrencia::MotorMutex;
use tp_besteffort::dominio::{ErrorReserva, Evento, MotorReserva};

const EVENTO: u32 = 1;
const AHORA: u64 = 1_700_000_000_000;

fn motor() -> Arc<dyn MotorReserva> {
    let evento = Evento::nuevo(EVENTO, "Partido de prueba", 2, 5).expect("grilla válida");
    Arc::new(MotorMutex::nuevo(vec![evento]))
}

fn solicitud(pedido: u64, asientos: &[u32]) -> SolicitudCompra {
    SolicitudCompra::nuevo(pedido, EVENTO, asientos.to_vec(), 7, 2000)
}

/// Orquestador con un registro falso, que se devuelve para mirar sus avisos.
fn armar(
    motor: &Arc<dyn MotorReserva>,
    pagos: GestorPagosFalso,
) -> (OrquestadorCompra, Arc<RegistroComprasFalso>) {
    let registro = Arc::new(RegistroComprasFalso::default());
    let orquestador = OrquestadorCompra::nuevo(Arc::clone(motor), Arc::new(pagos))
        .con_registro(Arc::clone(&registro) as _);
    (orquestador, registro)
}

#[test]
fn una_compra_aprobada_anota_el_cobro_y_despues_la_venta() {
    let motor = motor();
    let (orquestador, registro) = armar(&motor, GestorPagosFalso::nuevo(ResultadoCobro::Aprobado));

    let resultado = orquestador.comprar(&solicitud(1, &[2, 1]), AHORA);

    assert!(matches!(resultado, Ok(ResultadoCompra::Confirmada { .. })));
    assert_eq!(
        registro.avisos(),
        vec![
            Aviso::Cobro(1, ResultadoCobro::Aprobado, AHORA),
            Aviso::Venta(1, vec![1, 2], AHORA),
        ]
    );
}

#[test]
fn un_pago_rechazado_anota_el_cobro_pero_no_hay_venta() {
    let motor = motor();
    let rechazo = ResultadoCobro::Rechazado {
        motivo: String::from("sin fondos"),
    };
    let (orquestador, registro) = armar(&motor, GestorPagosFalso::nuevo(rechazo.clone()));

    let resultado = orquestador.comprar(&solicitud(1, &[1]), AHORA);

    assert!(matches!(resultado, Ok(ResultadoCompra::Rechazada { .. })));
    assert_eq!(registro.avisos(), vec![Aviso::Cobro(1, rechazo, AHORA)]);
}

#[test]
fn un_pago_incierto_anota_el_cobro_pero_no_hay_venta() {
    let motor = motor();
    let incierto = ResultadoCobro::Incierto {
        motivo: String::from("timeout"),
    };
    let (orquestador, registro) = armar(&motor, GestorPagosFalso::nuevo(incierto.clone()));

    let resultado = orquestador.comprar(&solicitud(1, &[1]), AHORA);

    assert!(matches!(
        resultado,
        Ok(ResultadoCompra::PagoIncierto { .. })
    ));
    assert_eq!(registro.avisos(), vec![Aviso::Cobro(1, incierto, AHORA)]);
}

#[test]
fn si_no_se_puede_reservar_no_se_cobra_ni_se_anota_nada() {
    let motor = motor();
    motor.reservar_asientos(EVENTO, &[1], 99, AHORA).unwrap();
    let (orquestador, registro) = armar(&motor, GestorPagosFalso::nuevo(ResultadoCobro::Aprobado));

    let resultado = orquestador.comprar(&solicitud(1, &[1]), AHORA);

    assert_eq!(resultado, Err(ErrorReserva::AsientoNoDisponible(1)));
    assert!(registro.avisos().is_empty());
}

#[test]
fn si_se_cobro_pero_no_se_pudo_confirmar_queda_el_cobro_y_no_la_venta() {
    let motor = motor();
    // Mientras se cobra, la reserva se libera: la confirmación posterior va a fallar.
    let liberar = {
        let motor = Arc::clone(&motor);
        move || {
            motor
                .liberar_reserva(EVENTO, 1)
                .expect("liberar la reserva")
        }
    };
    let pagos = GestorPagosFalso::con_efecto(ResultadoCobro::Aprobado, liberar);
    let (orquestador, registro) = armar(&motor, pagos);

    let resultado = orquestador.comprar(&solicitud(1, &[1]), AHORA);

    assert!(matches!(
        resultado,
        Ok(ResultadoCompra::ConfirmacionFallida { .. })
    ));
    assert_eq!(
        registro.avisos(),
        vec![Aviso::Cobro(1, ResultadoCobro::Aprobado, AHORA)]
    );
}
