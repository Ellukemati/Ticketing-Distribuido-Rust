//! Casos de concurrencia compartidos (`tests/comun`) ejecutados sobre `MotorReservaMock`.
//!
//! El mock es el punto de partida: si estos casos pasan acá, cada variante nueva debe
//! pasarlos igual. El evento 1 viene precargado y el 2 se agrega para K7.

mod comun;

use std::sync::Arc;
use tp_besteffort::constantes::{EVENTO_DEFAULT_ASIENTOS_POR_FILA, EVENTO_DEFAULT_FILAS};
use tp_besteffort::dominio::{Evento, MotorReservaMock};

const EVENTO: u32 = 1;
const OTRO_EVENTO: u32 = 2;

/// Motor nuevo con el evento 1 precargado.
fn motor() -> Arc<MotorReservaMock> {
    Arc::new(MotorReservaMock::nuevo())
}

#[test]
fn k1_mismos_asientos_un_solo_ganador() {
    comun::con_limite(motor(), |m| {
        comun::k1_mismos_asientos_un_solo_ganador(m, EVENTO)
    });
}

#[test]
fn k2_conjuntos_solapados_no_se_cuelgan_ni_se_pisan() {
    comun::con_limite(motor(), |m| {
        comun::k2_conjuntos_solapados_no_se_cuelgan_ni_se_pisan(m, EVENTO)
    });
}

#[test]
fn k3_venta_hasta_agotar_no_sobrevende() {
    comun::con_limite(motor(), |m| {
        comun::k3_venta_hasta_agotar_no_sobrevende(m, EVENTO)
    });
}

#[test]
fn k4_mismo_pedido_en_paralelo_es_idempotente() {
    comun::con_limite(motor(), |m| {
        comun::k4_mismo_pedido_en_paralelo_es_idempotente(m, EVENTO)
    });
}

#[test]
fn k5_un_ticket_entra_una_sola_vez() {
    comun::con_limite(motor(), |m| {
        comun::k5_un_ticket_entra_una_sola_vez(m, EVENTO)
    });
}

#[test]
fn k6_confirmar_y_liberar_en_carrera() {
    comun::con_limite(motor(), |m| {
        comun::k6_confirmar_y_liberar_en_carrera(m, EVENTO)
    });
}

#[test]
fn k7_eventos_independientes() {
    let motor = MotorReservaMock::nuevo();
    let otro = Evento::nuevo(
        OTRO_EVENTO,
        "Segundo evento",
        EVENTO_DEFAULT_FILAS,
        EVENTO_DEFAULT_ASIENTOS_POR_FILA,
    )
    .expect("grilla válida");
    motor.agregar_evento(otro).expect("alta del evento");

    comun::con_limite(Arc::new(motor), |m| {
        comun::k7_eventos_independientes(m, &[EVENTO, OTRO_EVENTO])
    });
}
