//! Pruebas del contrato `MotorReserva` sobre `MotorReservaMock`.
//!
//! El evento precargado es el 1, con 10 filas de 20 asientos (ids 1-20 en la fila 1).

use tp_besteffort::constantes::TTL_RESERVA_MS_DEFAULT;
use tp_besteffort::dominio::{
    ErrorReserva, MotorReserva, MotorReservaMock, Ticket, TipoSugerencia,
};

const EVENTO: u32 = 1;
const EVENTO_INEXISTENTE: u32 = 99;

#[test]
fn m1_sugerir_devuelve_la_calidad_de_la_sugerencia() {
    let motor = MotorReservaMock::nuevo();

    let sugerencia = motor.sugerir_asientos(EVENTO, 3, 0).expect("sugerencia");

    assert_eq!(sugerencia.asientos, vec![1, 2, 3]);
    assert_eq!(sugerencia.tipo, TipoSugerencia::Contigua);
}

#[test]
fn m2_confirmar_sin_reservar_se_rechaza() {
    let motor = MotorReservaMock::nuevo();

    assert_eq!(
        motor.confirmar_reserva(EVENTO, 7),
        Err(ErrorReserva::ReservaNoVigente(7))
    );
}

#[test]
fn m3_una_reserva_vencida_puede_ser_tomada_por_otro_pedido() {
    let motor = MotorReservaMock::nuevo();
    motor
        .reservar_asientos(EVENTO, &[1, 2], 1, 0)
        .expect("reserva del pedido 1");

    // Un instante antes de vencer, el asiento sigue ocupado.
    assert_eq!(
        motor.reservar_asientos(EVENTO, &[1], 2, TTL_RESERVA_MS_DEFAULT - 1),
        Err(ErrorReserva::AsientoNoDisponible(1))
    );
    // Al vencer, el pedido 2 lo toma y el pedido 1 pierde la reserva.
    motor
        .reservar_asientos(EVENTO, &[1], 2, TTL_RESERVA_MS_DEFAULT)
        .expect("reserva del pedido 2");
    assert_eq!(
        motor.confirmar_reserva(EVENTO, 1),
        Err(ErrorReserva::ReservaNoVigente(1))
    );
}

#[test]
fn m4_evento_inexistente() {
    let motor = MotorReservaMock::nuevo();
    let error = Err(ErrorReserva::EventoInexistente(EVENTO_INEXISTENTE));

    assert_eq!(
        motor.sugerir_asientos(EVENTO_INEXISTENTE, 1, 0).err(),
        error.clone().err()
    );
    assert_eq!(
        motor
            .reservar_asientos(EVENTO_INEXISTENTE, &[1], 1, 0)
            .err(),
        error.clone().err()
    );
    assert_eq!(
        motor.confirmar_reserva(EVENTO_INEXISTENTE, 1).err(),
        error.clone().err()
    );
    assert_eq!(motor.liberar_reserva(EVENTO_INEXISTENTE, 1), error);
}

#[test]
fn m5_un_asiento_solo_reservado_no_tiene_ticket_valido() {
    let motor = MotorReservaMock::nuevo();
    motor
        .reservar_asientos(EVENTO, &[1], 1, 0)
        .expect("reserva sin confirmar");

    let ticket_id = Ticket::emitir(EVENTO, 1, 1).ticket_id;

    assert_eq!(motor.validar_ingreso(EVENTO, &ticket_id, 1), Ok(false));
}

#[test]
fn m6_reconfirmar_no_habilita_un_segundo_ingreso() {
    let motor = MotorReservaMock::nuevo();
    motor
        .reservar_asientos(EVENTO, &[1], 1, 0)
        .expect("reserva");
    let tickets = motor.confirmar_reserva(EVENTO, 1).expect("confirmación");
    let ticket_id = tickets[0].ticket_id.clone();
    assert_eq!(motor.validar_ingreso(EVENTO, &ticket_id, 1), Ok(true));

    // Reintento de confirmación (p. ej. por un corte de red): mismo ticket, ya usado.
    let reconfirmados = motor.confirmar_reserva(EVENTO, 1).expect("idempotente");

    assert_eq!(reconfirmados.len(), 1);
    assert_eq!(reconfirmados[0].ticket_id, ticket_id);
    assert!(reconfirmados[0].usado);
    assert_eq!(motor.validar_ingreso(EVENTO, &ticket_id, 1), Ok(false));
}

#[test]
fn m7_liberar_devuelve_los_asientos_y_no_aplica_a_pedidos_confirmados() {
    let motor = MotorReservaMock::nuevo();
    motor
        .reservar_asientos(EVENTO, &[1, 2], 1, 0)
        .expect("reserva");

    assert_eq!(motor.liberar_reserva(EVENTO, 1), Ok(()));
    motor
        .reservar_asientos(EVENTO, &[1, 2], 2, 0)
        .expect("los asientos quedaron libres");

    motor.confirmar_reserva(EVENTO, 2).expect("confirmación");
    assert_eq!(
        motor.liberar_reserva(EVENTO, 2),
        Err(ErrorReserva::PedidoYaConfirmado(2))
    );
}

#[test]
fn m8_reservar_es_idempotente_por_pedido() {
    let motor = MotorReservaMock::nuevo();

    let primera = motor
        .reservar_asientos(EVENTO, &[2, 1], 1, 0)
        .expect("primera");
    let segunda = motor
        .reservar_asientos(EVENTO, &[1, 2], 1, 5000)
        .expect("reintento");

    assert_eq!(primera, segunda);
    assert_eq!(primera.asientos, vec![1, 2]);
    assert_eq!(primera.vence, TTL_RESERVA_MS_DEFAULT);
}

#[test]
fn m9_validar_ingreso_en_otro_evento_se_rechaza() {
    let motor = MotorReservaMock::nuevo();
    motor
        .reservar_asientos(EVENTO, &[1], 1, 0)
        .expect("reserva");
    let tickets = motor.confirmar_reserva(EVENTO, 1).expect("confirmación");

    assert_eq!(
        motor.validar_ingreso(EVENTO_INEXISTENTE, &tickets[0].ticket_id, 1),
        Ok(false)
    );
    // El ticket sigue vigente para su evento.
    assert_eq!(
        motor.validar_ingreso(EVENTO, &tickets[0].ticket_id, 1),
        Ok(true)
    );
}
