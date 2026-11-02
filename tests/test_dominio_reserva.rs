//! Pruebas de integración del dominio de eventos y reservas.

use tp_besteffort::dominio::{Evento, MotorReserva, MotorReservaMock};

#[test]
fn test_sugerir_asientos_contiguos_mismo_evento() {
    let evento = Evento::nuevo(1, "Boca vs River", 5, 10);
    let sugeridos = evento
        .sugerir_asientos_contiguos(3)
        .expect("Debe sugerir 3");
    assert_eq!(sugeridos, vec![1, 2, 3]);
}

#[test]
fn test_sugerir_asientos_contiguos_salto_fila() {
    let mut evento = Evento::nuevo(1, "Final Libertadores", 2, 4);
    // Ocupamos el asiento 2 y 3 de la fila 1 (asientos 1..4)
    evento.asientos[1].estado = tp_besteffort::dominio::EstadoAsiento::Vendido {
        ticket_id: "T1".into(),
    };
    evento.asientos[2].estado = tp_besteffort::dominio::EstadoAsiento::Vendido {
        ticket_id: "T2".into(),
    };

    // La fila 1 ya no tiene 3 contiguos. Pero la fila 2 (asientos 5..8) sí tiene 4 libres contiguos.
    let sugeridos = evento
        .sugerir_asientos_contiguos(3)
        .expect("Debe sugerir de la fila 2");
    assert_eq!(sugeridos, vec![5, 6, 7]);
}

#[test]
fn test_reserva_y_validacion_molinete_mock() {
    let motor = MotorReservaMock::nuevo();

    // 1. Sugerir 2 asientos
    let sugeridos = motor.sugerir_asientos(1, 2).expect("Debe sugerir");
    assert_eq!(sugeridos.len(), 2);

    // 2. Reservar asientos sugeridos
    let res = motor
        .reservar_asientos(1, &sugeridos, 42)
        .expect("Reserva OK");
    assert!(res.exito);
    assert_eq!(res.tickets.len(), 2);

    let ticket1 = &res.tickets[0];

    // 3. Primer ingreso en molinete: debe ser autorizado
    let ingreso_ok = motor
        .validar_ingreso(1, &ticket1.ticket_id, 1)
        .expect("Molinete");
    assert!(
        ingreso_ok,
        "El primer ingreso con ticket válido debe autorizarse"
    );

    // 4. Segundo ingreso con el mismo ticket (fraude): debe ser rechazado
    let ingreso_duplicado = motor
        .validar_ingreso(1, &ticket1.ticket_id, 1)
        .expect("Molinete");
    assert!(!ingreso_duplicado, "El ticket re-utilizado debe rechazarse");
}
