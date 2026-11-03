//! Pruebas unitarias para configuraciones CLI y entidades de dominio.

use tp_besteffort::constantes::{
    PUERTO_MOCK_MAIL_DEFAULT, PUERTO_MOCK_PAGOS_DEFAULT, RUTA_LOG_MAILS_DEFAULT,
    RUTA_LOG_PAGOS_DEFAULT, TTL_RESERVA_MS_DEFAULT,
};
use tp_besteffort::dominio::{Asiento, Evento, ResultadoReserva, Ticket};
use tp_besteffort::mocks::{ConfiguracionMockMail, ConfiguracionMockPagos};

#[test]
fn test_configuracion_mock_pagos_defaults_y_args() {
    let def = ConfiguracionMockPagos::default();
    assert_eq!(def.puerto, PUERTO_MOCK_PAGOS_DEFAULT);
    assert_eq!(def.ruta_log, RUTA_LOG_PAGOS_DEFAULT);
    assert!(!def.forzar_rechazo);
    assert!(!def.forzar_error);

    let args = vec![
        "mock_pagos".to_string(),
        "--puerto".to_string(),
        "8888".to_string(),
        "--latencia-ms".to_string(),
        "100".to_string(),
        "--forzar-rechazo".to_string(),
        "--log".to_string(),
        "logs/custom.jsonl".to_string(),
    ];

    let conf = ConfiguracionMockPagos::desde_argumentos(&args);
    assert_eq!(conf.puerto, 8888);
    assert_eq!(conf.latencia_ms, 100);
    assert!(conf.forzar_rechazo);
    assert!(!conf.forzar_error);
    assert_eq!(conf.ruta_log, "logs/custom.jsonl");

    let args_err = vec!["mock_pagos".to_string(), "--forzar-error".to_string()];
    let conf_err = ConfiguracionMockPagos::desde_argumentos(&args_err);
    assert!(conf_err.forzar_error);
    assert!(!conf_err.forzar_rechazo);
}

#[test]
fn test_configuracion_mock_mail_defaults_y_args() {
    let def = ConfiguracionMockMail::default();
    assert_eq!(def.puerto, PUERTO_MOCK_MAIL_DEFAULT);
    assert_eq!(def.ruta_log, RUTA_LOG_MAILS_DEFAULT);

    let args = vec![
        "mock_mail".to_string(),
        "--puerto".to_string(),
        "9999".to_string(),
        "--log".to_string(),
        "logs/custom_mails.log".to_string(),
    ];

    let conf = ConfiguracionMockMail::desde_argumentos(&args);
    assert_eq!(conf.puerto, 9999);
    assert_eq!(conf.ruta_log, "logs/custom_mails.log");
}

#[test]
fn test_evento_reserva_temporal_y_errores() {
    let mut evento = Evento::nuevo(1, "Superclásico", 2, 5).expect("grilla válida");

    // Reserva inicial exitosa
    let res = evento.reservar(100, &[1, 2], 0, TTL_RESERVA_MS_DEFAULT);
    assert!(res.is_ok());

    // Asiento ya ocupado produce error explícito
    let res_conflicto = evento.reservar(200, &[2, 3], 0, TTL_RESERVA_MS_DEFAULT);
    assert!(res_conflicto.is_err());

    // Asiento inexistente produce error de rango
    let res_inexistente = evento.reservar(300, &[999], 0, TTL_RESERVA_MS_DEFAULT);
    assert!(res_inexistente.is_err());
}

#[test]
fn test_entidades_dominio_auxiliares() {
    let asiento = Asiento::nuevo(1, 1, 1);
    assert!(asiento.esta_libre(0));

    let ticket = Ticket::nuevo("TK-001", 1, 1, 42);
    assert_eq!(ticket.ticket_id, "TK-001");
    assert_eq!(ticket.evento_id, 1);
    assert_eq!(ticket.asiento_id, 1);
    assert_eq!(ticket.pedido_id, 42);
    assert!(!ticket.usado);

    let emitido = Ticket::emitir(1, 7, 42);
    assert_eq!(emitido.ticket_id, "EV1-S7-P42");
    assert_eq!(emitido.asiento_id, 7);

    let resultado = ResultadoReserva {
        pedido: 42,
        evento_id: 1,
        asientos: vec![7, 8],
        vence: 1000,
    };
    assert_eq!(resultado.asientos.len(), 2);
}
