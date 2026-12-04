//! Pruebas de la reserva en 2 fases de `Evento`: reservar, confirmar, liberar y vencer.
//!
//! Todas usan una grilla de 2x4 (ids 1-4 en la fila 1 y 5-8 en la fila 2) y un
//! TTL de 1000 ms. El tiempo se pasa como parámetro, así que no hay esperas.

use tp_besteffort::dominio::{ErrorReserva, EstadoAsiento, Evento};

const TTL: u64 = 1000;
const TOTAL_ASIENTOS: usize = 8;

fn evento() -> Evento {
    Evento::nuevo(1, "Test", 2, 4).expect("grilla válida")
}

fn estado(evento: &Evento, id: u32) -> EstadoAsiento {
    evento
        .asiento(id)
        .expect("asiento existente")
        .estado()
        .clone()
}

fn reservado(pedido: u64, vence: u64) -> EstadoAsiento {
    EstadoAsiento::Reservado { pedido, vence }
}

fn suma_estados(evento: &Evento, ahora: u64) -> usize {
    let (libres, reservados, vendidos) = evento.contar_por_estado(ahora);
    libres + reservados + vendidos
}

#[test]
fn r1_reservar_asientos_libres_los_deja_reservados_con_vencimiento() {
    let mut evento = evento();

    assert_eq!(evento.reservar(10, &[1, 2], 0, TTL), Ok(1000));

    assert_eq!(estado(&evento, 1), reservado(10, 1000));
    assert_eq!(estado(&evento, 2), reservado(10, 1000));
    assert_eq!(estado(&evento, 3), EstadoAsiento::Libre);
    assert_eq!(evento.contar_por_estado(0), (6, 2, 0));
}

#[test]
fn r2_conflicto_es_todo_o_nada() {
    let mut evento = evento();
    evento.reservar(10, &[2], 0, TTL).expect("reserva inicial");

    let res = evento.reservar(11, &[3, 2], 0, TTL);

    assert_eq!(res, Err(ErrorReserva::AsientoNoDisponible(2)));
    assert_eq!(estado(&evento, 3), EstadoAsiento::Libre);
    assert_eq!(estado(&evento, 2), reservado(10, 1000));
}

#[test]
fn r3_no_se_puede_reservar_un_asiento_vendido() {
    let mut evento = evento();
    evento.reservar(10, &[1], 0, TTL).expect("reserva");
    evento.confirmar(10).expect("confirmación");

    assert_eq!(
        evento.reservar(11, &[1], 5000, TTL),
        Err(ErrorReserva::AsientoNoDisponible(1))
    );
}

#[test]
fn r4_asiento_inexistente() {
    let mut evento = evento();

    assert_eq!(
        evento.reservar(10, &[0], 0, TTL),
        Err(ErrorReserva::AsientoInexistente(0))
    );
    assert_eq!(
        evento.reservar(10, &[1, 999], 0, TTL),
        Err(ErrorReserva::AsientoInexistente(999))
    );
    assert_eq!(estado(&evento, 1), EstadoAsiento::Libre);
}

#[test]
fn r5_asientos_duplicados() {
    let mut evento = evento();

    assert_eq!(
        evento.reservar(10, &[1, 1], 0, TTL),
        Err(ErrorReserva::AsientosDuplicados(1))
    );
    assert_eq!(estado(&evento, 1), EstadoAsiento::Libre);
}

#[test]
fn r6_solicitud_vacia() {
    let mut evento = evento();

    assert_eq!(
        evento.reservar(10, &[], 0, TTL),
        Err(ErrorReserva::SolicitudVacia)
    );
}

#[test]
fn r7_reservar_es_idempotente_por_pedido_y_no_extiende_el_vencimiento() {
    let mut evento = evento();
    evento.reservar(10, &[1, 2], 0, TTL).expect("reserva");

    // Mismo conjunto (en otro orden) y más tarde: mismo resultado.
    assert_eq!(evento.reservar(10, &[2, 1], 500, TTL), Ok(1000));

    assert_eq!(estado(&evento, 1), reservado(10, 1000));
    assert_eq!(estado(&evento, 2), reservado(10, 1000));
}

#[test]
fn r8_mismo_pedido_con_otro_conjunto_se_rechaza() {
    let mut evento = evento();
    evento.reservar(10, &[1, 2], 0, TTL).expect("reserva");

    assert_eq!(
        evento.reservar(10, &[1, 3], 100, TTL),
        Err(ErrorReserva::PedidoConOtroConjunto(10))
    );
    assert_eq!(estado(&evento, 3), EstadoAsiento::Libre);
}

#[test]
fn r9_reservar_asientos_de_un_pedido_ya_confirmado_se_rechaza_por_disponibilidad() {
    let mut evento = evento();
    evento.reservar(10, &[1], 0, TTL).expect("reserva");
    evento.confirmar(10).expect("confirmación");

    assert_eq!(
        evento.reservar(10, &[1], 0, TTL),
        Err(ErrorReserva::AsientoNoDisponible(1))
    );
}

#[test]
fn r10_un_pedido_con_reserva_propia_vencida_puede_reservar_de_nuevo() {
    let mut evento = evento();
    evento.reservar(10, &[1, 2], 0, TTL).expect("reserva");

    // Vencida: ya no es "vigente", así que el conjunto distinto no es un conflicto.
    assert_eq!(evento.reservar(10, &[2, 3], 1000, TTL), Ok(2000));

    assert_eq!(estado(&evento, 1), EstadoAsiento::Libre);
    assert_eq!(estado(&evento, 2), reservado(10, 2000));
    assert_eq!(estado(&evento, 3), reservado(10, 2000));
    assert_eq!(suma_estados(&evento, 1000), TOTAL_ASIENTOS);
}

#[test]
fn r11_reservar_fallido_no_descarta_la_reserva_vencida_del_propio_pedido() {
    let mut evento = evento();
    evento.reservar(10, &[1, 2], 0, TTL).expect("vence en 1000");
    evento.reservar(11, &[3], 500, TTL).expect("vence en 1500");

    // El pedido 10 está vencido pero conserva sus asientos (D2). Pide el 3, que
    // está vigente a nombre del 11: debe fallar sin tocar nada.
    assert_eq!(
        evento.reservar(10, &[2, 3], 1000, TTL),
        Err(ErrorReserva::AsientoNoDisponible(3))
    );

    assert_eq!(estado(&evento, 1), reservado(10, 1000));
    assert_eq!(estado(&evento, 2), reservado(10, 1000));
    assert_eq!(estado(&evento, 3), reservado(11, 1500));
    assert_eq!(evento.confirmar(10), Ok(vec![1, 2]));
}

#[test]
fn r12_reservar_fallido_no_desaloja_a_otros_pedidos_vencidos() {
    let mut evento = evento();
    evento.reservar(10, &[1, 2], 0, TTL).expect("vence en 1000");
    evento.reservar(11, &[3], 500, TTL).expect("vence en 1500");

    // El 1 está vencido (se podría tomar) pero el 3 no: no se desaloja a nadie.
    assert_eq!(
        evento.reservar(12, &[1, 3], 1000, TTL),
        Err(ErrorReserva::AsientoNoDisponible(3))
    );

    assert_eq!(estado(&evento, 1), reservado(10, 1000));
    assert_eq!(estado(&evento, 2), reservado(10, 1000));
    assert_eq!(evento.confirmar(10), Ok(vec![1, 2]));
}

#[test]
fn v1_el_borde_del_vencimiento_cuenta_como_vencido() {
    let mut evento = evento();
    evento.reservar(10, &[1], 0, TTL).expect("reserva");

    assert_eq!(
        evento.reservar(11, &[1], 999, TTL),
        Err(ErrorReserva::AsientoNoDisponible(1))
    );
    assert_eq!(evento.reservar(11, &[1], 1000, TTL), Ok(2000));
    assert_eq!(estado(&evento, 1), reservado(11, 2000));
}

#[test]
fn v2_tomar_un_asiento_vencido_desaloja_al_pedido_anterior_completo() {
    let mut evento = evento();
    evento.reservar(10, &[1, 2], 0, TTL).expect("reserva");

    evento.reservar(11, &[1], 1000, TTL).expect("toma el 1");

    assert_eq!(estado(&evento, 2), EstadoAsiento::Libre);
    assert_eq!(
        evento.confirmar(10),
        Err(ErrorReserva::ReservaNoVigente(10))
    );
    assert_eq!(suma_estados(&evento, 1000), TOTAL_ASIENTOS);
}

#[test]
fn c1_confirmar_pasa_los_asientos_a_vendido() {
    let mut evento = evento();
    evento.reservar(10, &[1, 2], 0, TTL).expect("reserva");

    assert_eq!(evento.confirmar(10), Ok(vec![1, 2]));

    assert_eq!(estado(&evento, 1), EstadoAsiento::Vendido { pedido: 10 });
    assert_eq!(estado(&evento, 2), EstadoAsiento::Vendido { pedido: 10 });
    assert_eq!(evento.contar_por_estado(0), (6, 0, 2));
}

#[test]
fn c2_confirmar_vencido_se_acepta_si_el_asiento_sigue_a_nombre_del_pedido() {
    let mut evento = evento();
    evento.reservar(10, &[1, 2], 0, TTL).expect("reserva");

    // Vencida: cuenta como libre, pero nadie la tomó ni se barrió.
    assert_eq!(evento.contar_por_estado(5000), (8, 0, 0));
    assert_eq!(evento.confirmar(10), Ok(vec![1, 2]));
    assert_eq!(estado(&evento, 1), EstadoAsiento::Vendido { pedido: 10 });
}

#[test]
fn c2b_confirmar_despues_de_barrer_los_vencidos_se_rechaza() {
    let mut evento = evento();
    evento.reservar(10, &[1, 2], 0, TTL).expect("reserva");

    assert_eq!(evento.liberar_vencidos(1000), Ok(2));

    assert_eq!(
        evento.confirmar(10),
        Err(ErrorReserva::ReservaNoVigente(10))
    );
}

#[test]
fn c3_confirmar_dos_veces_se_rechaza_y_no_duplica_vendidos() {
    let mut evento = evento();
    evento.reservar(10, &[1, 2], 0, TTL).expect("reserva");

    assert_eq!(evento.confirmar(10), Ok(vec![1, 2]));
    assert_eq!(evento.cantidad_reservas_activas(), 0);
    assert_eq!(
        evento.confirmar(10),
        Err(ErrorReserva::ReservaNoVigente(10))
    );
    assert_eq!(evento.contar_por_estado(0), (6, 0, 2));
}

#[test]
fn c4_confirmar_un_pedido_inexistente() {
    let mut evento = evento();

    assert_eq!(
        evento.confirmar(99),
        Err(ErrorReserva::ReservaNoVigente(99))
    );
}

#[test]
fn c5_confirmar_no_acumula_historial_de_pedidos_vendidos() {
    let mut evento = evento();
    for id in 1..=TOTAL_ASIENTOS as u32 {
        evento
            .reservar(u64::from(id), &[id], 0, TTL)
            .expect("reserva");
        assert_eq!(evento.cantidad_reservas_activas(), 1);
        evento.confirmar(u64::from(id)).expect("confirmación");
        assert_eq!(evento.cantidad_reservas_activas(), 0);
    }

    assert_eq!(evento.contar_por_estado(0), (0, 0, TOTAL_ASIENTOS));
}

#[test]
fn l1_liberar_devuelve_los_asientos_a_libre_y_se_pueden_reservar() {
    let mut evento = evento();
    evento.reservar(10, &[1, 2], 0, TTL).expect("reserva");

    assert_eq!(evento.liberar(10), Ok(()));

    assert_eq!(estado(&evento, 1), EstadoAsiento::Libre);
    assert_eq!(evento.reservar(11, &[1, 2], 0, TTL), Ok(1000));
}

#[test]
fn l2_liberar_dos_veces_es_idempotente() {
    let mut evento = evento();
    evento.reservar(10, &[1], 0, TTL).expect("reserva");

    assert_eq!(evento.liberar(10), Ok(()));
    assert_eq!(evento.liberar(10), Ok(()));
    assert_eq!(evento.liberar(99), Ok(()));
}

#[test]
fn l3_liberar_un_pedido_confirmado_no_altera_asientos_vendidos() {
    let mut evento = evento();
    evento.reservar(10, &[1], 0, TTL).expect("reserva");
    evento.confirmar(10).expect("confirmación");

    assert_eq!(evento.liberar(10), Ok(()));
    assert_eq!(estado(&evento, 1), EstadoAsiento::Vendido { pedido: 10 });
}

#[test]
fn l4_liberar_vencidos_solo_libera_los_vencidos() {
    let mut evento = evento();
    evento.reservar(10, &[1, 2], 0, TTL).expect("vence en 1000");
    evento.reservar(11, &[3], 500, TTL).expect("vence en 1500");

    assert_eq!(evento.liberar_vencidos(1000), Ok(2));

    assert_eq!(estado(&evento, 1), EstadoAsiento::Libre);
    assert_eq!(estado(&evento, 3), reservado(11, 1500));
}

#[test]
fn t1_vendido_es_terminal() {
    let mut evento = evento();
    evento.reservar(10, &[1], 0, TTL).expect("reserva");
    evento.confirmar(10).expect("confirmación");

    assert_eq!(evento.liberar_vencidos(u64::MAX), Ok(0));

    assert_eq!(estado(&evento, 1), EstadoAsiento::Vendido { pedido: 10 });
    assert_eq!(evento.contar_por_estado(u64::MAX), (7, 0, 1));
}

#[test]
fn t2_la_suma_de_estados_es_siempre_el_total() {
    let mut evento = evento();
    assert_eq!(suma_estados(&evento, 0), TOTAL_ASIENTOS);

    evento.reservar(10, &[1, 2, 3], 0, TTL).expect("reserva");
    assert_eq!(suma_estados(&evento, 0), TOTAL_ASIENTOS);

    evento.confirmar(10).expect("confirmación");
    evento.reservar(11, &[5, 6], 0, TTL).expect("reserva");
    assert_eq!(suma_estados(&evento, 0), TOTAL_ASIENTOS);

    evento.reservar(12, &[5], 1000, TTL).expect("toma vencido");
    assert_eq!(suma_estados(&evento, 1000), TOTAL_ASIENTOS);

    evento.liberar(12).expect("liberación");
    assert_eq!(suma_estados(&evento, 1000), TOTAL_ASIENTOS);
    assert_eq!(evento.contar_por_estado(1000), (5, 0, 3));
}

#[test]
fn s1_sugerir_trata_la_reserva_vencida_como_libre() {
    let mut evento = evento();
    evento.reservar(1, &[2], 0, TTL).expect("reserva");

    // Reserva vigente: la fila 1 queda partida y se sugiere la fila 2.
    let vigente = evento.sugerir_asientos(3, 999).expect("sugerencia");
    assert_eq!(vigente.asientos, vec![5, 6, 7]);
    // Reserva vencida: el asiento 2 vuelve a contar y alcanza la fila 1.
    let vencida = evento.sugerir_asientos(3, 1000).expect("sugerencia");
    assert_eq!(vencida.asientos, vec![1, 2, 3]);
}

#[test]
fn n1_dimensiones_invalidas() {
    assert!(matches!(
        Evento::nuevo(1, "x", 0, 10),
        Err(ErrorReserva::DimensionInvalida)
    ));
    assert!(matches!(
        Evento::nuevo(1, "x", 10, 0),
        Err(ErrorReserva::DimensionInvalida)
    ));
    assert!(matches!(
        Evento::nuevo(1, "x", u32::MAX, 2),
        Err(ErrorReserva::DimensionInvalida)
    ));
}
