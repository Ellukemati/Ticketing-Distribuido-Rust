//! Pruebas de integración del dominio de eventos y reservas.

use tp_besteffort::dominio::{Evento, MotorReserva, MotorReservaMock};

const TTL: u64 = 1000;

#[test]
fn test_sugerir_asientos_contiguos_mismo_evento() {
    let evento = Evento::nuevo(1, "Boca vs River", 5, 10).expect("grilla válida");
    let sugeridos = evento.sugerir_asientos(3, 0).expect("Debe sugerir 3");
    assert_eq!(sugeridos.asientos, vec![1, 2, 3]);
}

#[test]
fn test_sugerir_asientos_contiguos_salto_fila() {
    let mut evento = Evento::nuevo(1, "Final Libertadores", 2, 4).expect("grilla válida");
    // Vendemos los asientos 2 y 3 de la fila 1 (asientos 1..4)
    evento.reservar(1, &[2, 3], 0, TTL).expect("reserva");
    evento.confirmar(1).expect("confirmación");

    // La fila 1 ya no tiene 3 contiguos. Pero la fila 2 (asientos 5..8) sí tiene 4 libres contiguos.
    let sugeridos = evento
        .sugerir_asientos(3, 0)
        .expect("Debe sugerir de la fila 2");
    assert_eq!(sugeridos.asientos, vec![5, 6, 7]);
}

#[test]
fn test_reserva_y_validacion_molinete_mock() {
    let motor = MotorReservaMock::nuevo();

    // 1. Sugerir 2 asientos
    let sugerencia = motor.sugerir_asientos(1, 2, 0).expect("Debe sugerir");
    assert_eq!(sugerencia.asientos.len(), 2);

    // 2. Reservar asientos sugeridos
    let reserva = motor
        .reservar_asientos(1, &sugerencia.asientos, 42, 0)
        .expect("Reserva OK");
    assert_eq!(reserva.asientos, sugerencia.asientos);

    // 3. Confirmar la compra: un ticket por asiento
    let tickets = motor.confirmar_reserva(1, 42).expect("Confirmación OK");
    assert_eq!(tickets.len(), 2);
    let ticket1 = &tickets[0];

    // 4. Primer ingreso en molinete: debe ser autorizado
    let ingreso_ok = motor
        .validar_ingreso(1, &ticket1.ticket_id, 1)
        .expect("Molinete");
    assert!(
        ingreso_ok,
        "El primer ingreso con ticket válido debe autorizarse"
    );

    // 5. Segundo ingreso con el mismo ticket (fraude): debe ser rechazado
    let ingreso_duplicado = motor
        .validar_ingreso(1, &ticket1.ticket_id, 1)
        .expect("Molinete");
    assert!(!ingreso_duplicado, "El ticket re-utilizado debe rechazarse");
}
