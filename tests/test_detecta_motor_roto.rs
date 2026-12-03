//! Comprueba que los casos de `tests/comun` detectan defectos reales de concurrencia.
//!
//! Primero un control: el motor de prueba sin defecto pasa los siete casos. Después, con
//! cada defecto inyectado, el caso correspondiente tiene que fallar. Como el control y el
//! motor roto solo se diferencian en el defecto, ese defecto es la causa del fallo.
//!
//! Los tests con `should_panic` pasan cuando el caso falla.

mod comun;
mod roto;

use roto::{Defecto, MotorReservaRoto};
use std::sync::Arc;
use std::time::Duration;
use tp_besteffort::constantes::{EVENTO_DEFAULT_ASIENTOS_POR_FILA, EVENTO_DEFAULT_FILAS};
use tp_besteffort::dominio::Evento;

const EVENTO: u32 = 1;
const OTRO_EVENTO: u32 = 2;

/// Límite corto para los casos que se espera que se cuelguen.
const LIMITE_CORTO: Duration = Duration::from_secs(3);

/// Motor con `defecto` y los eventos 1 y 2, recién creados.
fn motor(defecto: Defecto) -> Arc<MotorReservaRoto> {
    let motor = MotorReservaRoto::nuevo(defecto);
    for id in [EVENTO, OTRO_EVENTO] {
        let evento = Evento::nuevo(
            id,
            "Evento de prueba",
            EVENTO_DEFAULT_FILAS,
            EVENTO_DEFAULT_ASIENTOS_POR_FILA,
        )
        .expect("grilla válida");
        motor.agregar_evento(evento).expect("alta del evento");
    }
    Arc::new(motor)
}

#[test]
fn control_sin_defecto_pasa_todos_los_casos() {
    let sano = || motor(Defecto::Ninguno);
    comun::con_limite(sano(), |m| {
        comun::k1_mismos_asientos_un_solo_ganador(m, EVENTO)
    });
    comun::con_limite(sano(), |m| {
        comun::k2_conjuntos_solapados_no_se_cuelgan_ni_se_pisan(m, EVENTO)
    });
    comun::con_limite(sano(), |m| {
        comun::k3_venta_hasta_agotar_no_sobrevende(m, EVENTO)
    });
    comun::con_limite(sano(), |m| {
        comun::k4_mismo_pedido_en_paralelo_confirma_una_sola_vez(m, EVENTO)
    });
    comun::con_limite(sano(), |m| {
        comun::k5_un_ticket_entra_una_sola_vez(m, EVENTO)
    });
    comun::con_limite(sano(), |m| {
        comun::k6_confirmar_y_liberar_en_carrera(m, EVENTO)
    });
    comun::con_limite(sano(), |m| {
        comun::k7_eventos_independientes(m, &[EVENTO, OTRO_EVENTO])
    });
}

#[test]
#[should_panic(expected = "único ganador")]
fn la_actualizacion_perdida_la_detecta_k1() {
    comun::con_limite(motor(Defecto::ActualizacionPerdida), |m| {
        comun::k1_mismos_asientos_un_solo_ganador(m, EVENTO)
    });
}

#[test]
#[should_panic(expected = "dos pedidos")]
fn la_actualizacion_perdida_la_detecta_k2() {
    comun::con_limite(motor(Defecto::ActualizacionPerdida), |m| {
        comun::k2_conjuntos_solapados_no_se_cuelgan_ni_se_pisan(m, EVENTO)
    });
}

// Sin `expected`: según la carrera, K3 falla en un hilo (confirmar una reserva pisada) o
// al verificar la venta (tickets de más o repetidos). Las dos son detecciones válidas.
#[test]
#[should_panic]
fn la_actualizacion_perdida_la_detecta_k3() {
    comun::con_limite(motor(Defecto::ActualizacionPerdida), |m| {
        comun::k3_venta_hasta_agotar_no_sobrevende(m, EVENTO)
    });
}

#[test]
#[should_panic(expected = "exactamente una vez")]
fn la_validacion_no_atomica_la_detecta_k5() {
    comun::con_limite(motor(Defecto::ValidarNoAtomico), |m| {
        comun::k5_un_ticket_entra_una_sola_vez(m, EVENTO)
    });
}

#[test]
#[should_panic(expected = "posible deadlock")]
fn los_locks_invertidos_los_detecta_k6() {
    comun::con_limite_de(LIMITE_CORTO, motor(Defecto::LocksInvertidos), |m| {
        comun::k6_confirmar_y_liberar_en_carrera(m, EVENTO)
    });
}
