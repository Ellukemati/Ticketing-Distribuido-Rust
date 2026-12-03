//! Pruebas unitarias y de concurrencia para `RegistroTickets` (molinetes lock-free).

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Barrier;
use std::thread;
use tp_besteffort::concurrencia::RegistroTickets;
use tp_besteffort::dominio::Ticket;

const EVENTO: u32 = 1;
const OTRO_EVENTO: u32 = 2;

#[test]
fn emitir_habilita_el_ticket_y_validar_lo_consume_una_sola_vez() {
    let registro = RegistroTickets::nuevo(EVENTO, 10);
    let ticket = Ticket::emitir(EVENTO, 3, 42).ticket_id;

    assert!(!registro.puede_ingresar(&ticket));
    assert!(!registro.validar_ingreso(&ticket));
    assert_eq!(registro.ingresados(), 0);

    registro.emitir(3, 42);
    assert!(registro.puede_ingresar(&ticket));
    assert!(registro.validar_ingreso(&ticket));
    assert_eq!(registro.ingresados(), 1);

    // Un segundo intento sobre el mismo ticket siempre se deniega sin volver a sumar.
    assert!(!registro.puede_ingresar(&ticket));
    assert!(!registro.validar_ingreso(&ticket));
    assert_eq!(registro.ingresados(), 1);
}

#[test]
fn emitir_sobre_un_ticket_ya_emitido_o_usado_no_lo_pisa_ni_rehabilita() {
    let registro = RegistroTickets::nuevo(EVENTO, 10);
    let original = Ticket::emitir(EVENTO, 1, 10).ticket_id;
    let otro_pedido = Ticket::emitir(EVENTO, 1, 99).ticket_id;

    registro.emitir(1, 10);
    // Re-emitir con otro pedido no cambia el dueño mientras está emitido.
    registro.emitir(1, 99);
    assert!(!registro.puede_ingresar(&otro_pedido));
    assert!(registro.validar_ingreso(&original));
    assert_eq!(registro.ingresados(), 1);

    // Re-emitir tras consumirse no rehabilita ni el ticket original ni uno nuevo.
    registro.emitir(1, 10);
    registro.emitir(1, 99);
    assert!(!registro.puede_ingresar(&original));
    assert!(!registro.validar_ingreso(&original));
    assert!(!registro.validar_ingreso(&otro_pedido));
    assert_eq!(registro.ingresados(), 1);
}

#[test]
fn rechaza_formatos_no_canonicos_overflow_asiento_cero_evento_ajeno_y_fuera_de_rango() {
    let registro = RegistroTickets::nuevo(EVENTO, 10);
    registro.emitir(1, 7);
    let valido = Ticket::emitir(EVENTO, 1, 7).ticket_id;

    let invalidos = [
        "",
        "cualquier-cosa",
        "EV1-S+1-P7",
        "EV1-S01-P7",
        "EV1-S1-P07",
        "EV1-S1-P007",
        "EV1-S1-P+7",
        "EV01-S1-P7",
        "EV+1-S1-P7",
        "EV1-S-1-P7",
        "EV1-S1-P-7",
        "EV1-S0-P7",
        "EV1-S11-P7",
        "EV1-S4294967296-P7",
        "EV4294967296-S1-P7",
        "EV1-S1-P99999999999999999999999999",
        "EV2-S1-P7",
        "EV1-S1-P8",
        "EV1-S1-P7-extra",
        " EV1-S1-P7",
        "EV1-S1-P7 ",
    ];

    for invalido in invalidos {
        assert!(
            !registro.puede_ingresar(invalido),
            "puede_ingresar debió rechazar {invalido:?}"
        );
        assert!(
            !registro.validar_ingreso(invalido),
            "validar_ingreso debió rechazar {invalido:?}"
        );
    }
    assert_eq!(registro.ingresados(), 0);

    // Ningún rechazo consumió el ticket legítimo.
    assert!(registro.puede_ingresar(&valido));
    assert!(registro.validar_ingreso(&valido));
    assert_eq!(registro.ingresados(), 1);
}

#[test]
fn soporta_pedido_id_cero_con_formato_canonico() {
    let registro = RegistroTickets::nuevo(EVENTO, 5);
    registro.emitir(2, 0);

    assert!(!registro.puede_ingresar("EV1-S2-P00"));
    assert!(!registro.puede_ingresar("EV1-S2-P+0"));
    assert!(registro.puede_ingresar("EV1-S2-P0"));
    assert!(registro.validar_ingreso("EV1-S2-P0"));
    assert!(!registro.validar_ingreso("EV1-S2-P0"));
    assert_eq!(registro.ingresados(), 1);
}

#[test]
fn cien_molinetes_concurrentes_por_el_mismo_ticket_dejan_entrar_exactamente_uno() {
    const MOLINETES: usize = 100;
    let registro = RegistroTickets::nuevo(EVENTO, 20);
    registro.emitir(5, 123);
    let ticket = Ticket::emitir(EVENTO, 5, 123).ticket_id;

    let barrera = Barrier::new(MOLINETES);
    let ganadores = AtomicUsize::new(0);

    thread::scope(|s| {
        for _ in 0..MOLINETES {
            let (registro, ticket, barrera, ganadores) = (&registro, &ticket, &barrera, &ganadores);
            s.spawn(move || {
                barrera.wait();
                if registro.validar_ingreso(ticket) {
                    ganadores.fetch_add(1, Ordering::Relaxed);
                }
            });
        }
    });

    assert_eq!(ganadores.load(Ordering::SeqCst), 1);
    assert_eq!(registro.ingresados(), 1);
    assert!(!registro.validar_ingreso(&ticket));
}

#[test]
fn molinetes_concurrentes_sobre_muchos_tickets_coinciden_con_ingresados() {
    const ASIENTOS: u32 = 500;
    const HILOS: usize = 16;
    let registro = RegistroTickets::nuevo(EVENTO, ASIENTOS as usize);
    let tickets: Vec<String> = (1..=ASIENTOS)
        .map(|asiento| {
            let pedido = u64::from(asiento) * 10;
            registro.emitir(asiento, pedido);
            Ticket::emitir(EVENTO, asiento, pedido).ticket_id
        })
        .collect();

    let barrera = Barrier::new(HILOS);
    let aceptados = AtomicUsize::new(0);

    thread::scope(|s| {
        for _ in 0..HILOS {
            let (registro, tickets, barrera, aceptados) =
                (&registro, &tickets, &barrera, &aceptados);
            s.spawn(move || {
                barrera.wait();
                for ticket in tickets {
                    if registro.validar_ingreso(ticket) {
                        aceptados.fetch_add(1, Ordering::Relaxed);
                    }
                }
            });
        }
    });

    assert_eq!(aceptados.load(Ordering::SeqCst), ASIENTOS as usize);
    assert_eq!(registro.ingresados(), ASIENTOS as usize);
}

#[test]
fn desde_tickets_restaura_emitidos_y_usados_sin_doble_conteo_ni_rehabilitacion() {
    let mut usado = Ticket::emitir(EVENTO, 1, 10);
    usado.usado = true;
    let libre = Ticket::emitir(EVENTO, 2, 10);
    let duplicado_no_usado = Ticket::emitir(EVENTO, 1, 10);
    let de_otro_evento = Ticket::emitir(OTRO_EVENTO, 3, 20);
    let fuera_de_rango = Ticket::emitir(EVENTO, 99, 30);

    let tickets = [
        usado.clone(),
        libre.clone(),
        duplicado_no_usado,
        de_otro_evento,
        fuera_de_rango,
    ];
    let registro = RegistroTickets::desde_tickets(EVENTO, 10, tickets.iter());

    assert_eq!(registro.ingresados(), 1);
    assert!(!registro.puede_ingresar(&usado.ticket_id));
    assert!(!registro.validar_ingreso(&usado.ticket_id));
    assert!(registro.puede_ingresar(&libre.ticket_id));
    assert!(registro.validar_ingreso(&libre.ticket_id));
    assert_eq!(registro.ingresados(), 2);

    // Un replay posterior de emitir no resetea los tickets ya usados.
    registro.emitir(1, 10);
    registro.emitir(2, 10);
    assert!(!registro.validar_ingreso(&usado.ticket_id));
    assert!(!registro.validar_ingreso(&libre.ticket_id));
    assert_eq!(registro.ingresados(), 2);
}
