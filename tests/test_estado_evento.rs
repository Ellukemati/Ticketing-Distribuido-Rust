//! Pruebas de `EstadoEvento`: el evento más sus tickets, sin sincronización.
//!
//! Usan una grilla de 2x4 (ids 1-4 en la fila 1 y 5-8 en la fila 2), el evento 1 y un TTL
//! de 1000 ms. El tiempo se pasa como parámetro, así que no hay esperas.

use tp_besteffort::concurrencia::EstadoEvento;
use tp_besteffort::dominio::{ErrorReserva, Evento, ResultadoReserva, Ticket, TipoSugerencia};

const EVENTO: u32 = 1;
const OTRO_EVENTO: u32 = 2;
const TTL: u64 = 1000;

fn evento() -> Evento {
    Evento::nuevo(EVENTO, "Test", 2, 4).expect("grilla válida")
}

fn estado() -> EstadoEvento {
    EstadoEvento::nuevo(evento())
}

fn ticket_id(asiento: u32, pedido: u64) -> String {
    Ticket::emitir(EVENTO, asiento, pedido).ticket_id
}

#[test]
fn e1_confirmar_emite_un_ticket_por_asiento_con_id_determinista() {
    let mut estado = estado();
    estado.reservar(10, &[2, 1], 0, TTL).expect("reserva");

    let tickets = estado.confirmar(10).expect("confirmación");

    assert_eq!(
        tickets,
        vec![
            Ticket::nuevo("EV1-S1-P10", EVENTO, 1, 10),
            Ticket::nuevo("EV1-S2-P10", EVENTO, 2, 10),
        ]
    );
}

#[test]
fn e2_reconfirmar_devuelve_los_mismos_tickets_sin_rehabilitar_los_usados() {
    let mut estado = estado();
    estado.reservar(10, &[1, 2], 0, TTL).expect("reserva");
    estado.confirmar(10).expect("confirmación");
    assert!(estado.validar_ingreso(&ticket_id(1, 10)));

    let reconfirmados = estado.confirmar(10).expect("idempotente");

    let ids: Vec<&str> = reconfirmados.iter().map(|t| t.ticket_id.as_str()).collect();
    let usados: Vec<bool> = reconfirmados.iter().map(|t| t.usado).collect();
    assert_eq!(ids, vec!["EV1-S1-P10", "EV1-S2-P10"]);
    assert_eq!(usados, vec![true, false]);
    assert!(!estado.validar_ingreso(&ticket_id(1, 10)));
    assert!(estado.validar_ingreso(&ticket_id(2, 10)));
}

#[test]
fn e3_un_ticket_se_valida_una_sola_vez() {
    let mut estado = estado();
    estado.reservar(10, &[1], 0, TTL).expect("reserva");
    estado.confirmar(10).expect("confirmación");

    assert!(estado.validar_ingreso(&ticket_id(1, 10)));
    assert!(!estado.validar_ingreso(&ticket_id(1, 10)));
    assert!(!estado.validar_ingreso(&ticket_id(1, 10)));
}

#[test]
fn e4_se_rechaza_un_ticket_de_otro_evento_o_inexistente() {
    let mut estado = estado();
    estado.reservar(10, &[1], 0, TTL).expect("reserva");
    estado.confirmar(10).expect("confirmación");

    let de_otro_evento = Ticket::emitir(OTRO_EVENTO, 1, 10).ticket_id;
    assert!(!estado.validar_ingreso(&de_otro_evento));
    assert!(!estado.validar_ingreso("no-existe"));
    assert!(!estado.validar_ingreso(""));
    // Ningún rechazo consumió el ticket legítimo.
    assert!(estado.validar_ingreso(&ticket_id(1, 10)));
}

#[test]
fn e5_un_asiento_solo_reservado_no_tiene_ticket_valido() {
    let mut estado = estado();
    estado.reservar(10, &[1], 0, TTL).expect("reserva");

    assert!(!estado.validar_ingreso(&ticket_id(1, 10)));

    // Rechazar no lo inutiliza: al confirmar, el ticket sí entra.
    estado.confirmar(10).expect("confirmación");
    assert!(estado.validar_ingreso(&ticket_id(1, 10)));
}

#[test]
fn e6a_sugerir_coincide_con_el_evento_y_no_modifica_nada() {
    let estado = estado();
    let referencia = evento();

    let sugerencia = estado.sugerir(3, 0).expect("sugerencia");

    assert_eq!(Ok(sugerencia.clone()), referencia.sugerir_asientos(3, 0));
    assert_eq!(sugerencia.asientos, vec![1, 2, 3]);
    assert_eq!(sugerencia.tipo, TipoSugerencia::Contigua);
    assert_eq!(estado.evento().contar_por_estado(0), (8, 0, 0));
    assert_eq!(estado.sugerir(0, 0), Err(ErrorReserva::CantidadInvalida));
}

#[test]
fn e6b_reservar_devuelve_los_asientos_ordenados_y_el_vencimiento() {
    let mut estado = estado();

    let reserva = estado.reservar(10, &[3, 1, 2], 500, TTL);

    assert_eq!(
        reserva,
        Ok(ResultadoReserva {
            pedido: 10,
            evento_id: EVENTO,
            asientos: vec![1, 2, 3],
            vence: 1500,
        })
    );
    // Idempotente: repetir devuelve lo mismo, sin extender el vencimiento.
    assert_eq!(estado.reservar(10, &[2, 3, 1], 900, TTL), reserva);
}

#[test]
fn e6c_los_errores_del_evento_se_propagan_sin_cambios() {
    let mut estado = estado();
    estado.reservar(10, &[1, 2], 0, TTL).expect("reserva");

    assert_eq!(
        estado.reservar(11, &[2, 3], 0, TTL),
        Err(ErrorReserva::AsientoNoDisponible(2))
    );
    assert_eq!(
        estado.reservar(11, &[99], 0, TTL),
        Err(ErrorReserva::AsientoInexistente(99))
    );
    assert_eq!(
        estado.confirmar(99),
        Err(ErrorReserva::ReservaNoVigente(99))
    );

    estado.confirmar(10).expect("confirmación");
    assert_eq!(
        estado.liberar(10),
        Err(ErrorReserva::PedidoYaConfirmado(10))
    );
}

#[test]
fn e6d_liberar_devuelve_los_asientos_y_es_idempotente() {
    let mut estado = estado();
    estado.reservar(10, &[1, 2], 0, TTL).expect("reserva");

    assert_eq!(estado.liberar(10), Ok(()));
    assert_eq!(estado.liberar(10), Ok(()));

    estado
        .reservar(11, &[1, 2], 0, TTL)
        .expect("los asientos quedaron libres");
}

#[test]
fn e7_confirmar_rechazado_no_emite_tickets() {
    let mut estado = estado();

    assert_eq!(
        estado.confirmar(10),
        Err(ErrorReserva::ReservaNoVigente(10))
    );

    // Aunque después se reserve el mismo pedido, ningún ticket quedó emitido de antemano.
    estado.reservar(10, &[1], 0, TTL).expect("reserva");
    assert!(!estado.validar_ingreso(&ticket_id(1, 10)));
}
