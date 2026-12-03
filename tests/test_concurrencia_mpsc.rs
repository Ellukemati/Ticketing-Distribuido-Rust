//! Casos de concurrencia compartidos (`tests/comun`) ejecutados sobre `MotorMpsc`.
//!
//! Además de K1 a K7, pruebas de lo que los casos compartidos no ven:
//!
//! - `cat1` y `cat2`: el catálogo (evento inexistente y validación en otro evento), que en
//!   este motor es la búsqueda del emisor del hilo dueño.
//! - `cierre1`: el `Drop` del motor, que debe soltar los emisores antes de esperar a los
//!   hilos. Los casos K también lo ejercitan, porque `con_limite` suelta el motor dentro
//!   de su límite de tiempo.
//!
//! Las pruebas de `CanalCerrado` están dentro de `src/concurrencia/motor_mpsc.rs`, porque
//! desde la API pública no se puede matar a un hilo dueño.

mod comun;

use std::sync::Arc;
use tp_besteffort::concurrencia::MotorMpsc;
use tp_besteffort::constantes::{EVENTO_DEFAULT_ASIENTOS_POR_FILA, EVENTO_DEFAULT_FILAS};
use tp_besteffort::dominio::{ErrorReserva, Evento, MotorReserva, Ticket};

const EVENTO: u32 = 1;
const OTRO_EVENTO: u32 = 2;
const EVENTO_INEXISTENTE: u32 = 99;

/// Motor nuevo con los eventos 1 y 2, ambos con la grilla por defecto.
fn motor() -> Arc<MotorMpsc> {
    let eventos = [EVENTO, OTRO_EVENTO]
        .into_iter()
        .map(|id| {
            Evento::nuevo(
                id,
                "Evento de prueba",
                EVENTO_DEFAULT_FILAS,
                EVENTO_DEFAULT_ASIENTOS_POR_FILA,
            )
            .expect("grilla válida")
        })
        .collect();
    Arc::new(MotorMpsc::nuevo(eventos))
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
fn k4_mismo_pedido_en_paralelo_confirma_una_sola_vez() {
    comun::con_limite(motor(), |m| {
        comun::k4_mismo_pedido_en_paralelo_confirma_una_sola_vez(m, EVENTO)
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
    comun::con_limite(motor(), |m| {
        comun::k7_eventos_independientes(m, &[EVENTO, OTRO_EVENTO])
    });
}

#[test]
fn cat1_un_evento_inexistente_se_rechaza_en_todas_las_operaciones() {
    let motor = motor();
    let error = ErrorReserva::EventoInexistente(EVENTO_INEXISTENTE);

    assert_eq!(
        motor.sugerir_asientos(EVENTO_INEXISTENTE, 1, 0).err(),
        Some(error.clone())
    );
    assert_eq!(
        motor
            .reservar_asientos(EVENTO_INEXISTENTE, &[1], 1, 0)
            .err(),
        Some(error.clone())
    );
    assert_eq!(
        motor.confirmar_reserva(EVENTO_INEXISTENTE, 1).err(),
        Some(error.clone())
    );
    assert_eq!(
        motor.liberar_reserva(EVENTO_INEXISTENTE, 1),
        Err(error.clone())
    );
    // Validar un ingreso en un evento inexistente no es un error: el ticket simplemente no entra.
    assert_eq!(
        motor.validar_ingreso(EVENTO_INEXISTENTE, "EV99-S1-P1", 1),
        Ok(false)
    );
}

#[test]
fn cat2_un_ticket_solo_vale_en_su_evento() {
    let motor = motor();
    motor
        .reservar_asientos(EVENTO, &[1], 1, 0)
        .expect("reserva");
    let ticket_id = Ticket::emitir(EVENTO, 1, 1).ticket_id;
    motor.confirmar_reserva(EVENTO, 1).expect("confirmación");

    assert_eq!(motor.validar_ingreso(OTRO_EVENTO, &ticket_id, 1), Ok(false));
    // El rechazo en otro evento no consumió el ticket.
    assert_eq!(motor.validar_ingreso(EVENTO, &ticket_id, 1), Ok(true));
}

#[test]
fn cierre1_soltar_el_motor_sin_operaciones_no_se_cuelga() {
    // `con_limite` suelta el motor dentro de su límite de tiempo: si el `Drop` esperara a
    // los hilos antes de soltar los emisores, el caso fallaría por "posible deadlock".
    comun::con_limite(motor(), |_| {});
}
