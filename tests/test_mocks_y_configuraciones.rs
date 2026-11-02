//! Pruebas unitarias para configuraciones CLI y entidades de dominio.

use tp_besteffort::constantes::{
    PUERTO_MOCK_MAIL_DEFAULT, PUERTO_MOCK_PAGOS_DEFAULT, RUTA_LOG_MAILS_DEFAULT,
    RUTA_LOG_PAGOS_DEFAULT,
};
use tp_besteffort::dominio::{Asiento, EstadoAsiento, Evento, ResultadoReserva, Ticket};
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
    let mut evento = Evento::nuevo(1, "Superclásico", 2, 5);

    // Reserva inicial exitosa
    let res = evento.reservar_temporalmente(&[1, 2], 100, 5000);
    assert!(res.is_ok());

    // Asiento ya ocupado produce error explícito
    let res_conflicto = evento.reservar_temporalmente(&[2, 3], 200, 5000);
    assert!(res_conflicto.is_err());

    // Asiento inexistente produce error de rango
    let res_inexistente = evento.reservar_temporalmente(&[999], 300, 5000);
    assert!(res_inexistente.is_err());
}

#[test]
fn test_entidades_dominio_auxiliares() {
    let asiento = Asiento::nuevo(1, 1, 1);
    assert!(asiento.esta_libre());

    let ticket = Ticket::nuevo("TK-001", 1, 1, 42);
    assert_eq!(ticket.ticket_id, "TK-001");
    assert_eq!(ticket.evento_id, 1);
    assert_eq!(ticket.asiento_id, 1);
    assert_eq!(ticket.cliente_id, 42);

    let res_exito = ResultadoReserva::exitoso("TX-99", vec![ticket]);
    assert!(res_exito.exito);
    assert_eq!(res_exito.tickets.len(), 1);

    let res_fallo = ResultadoReserva::fallo("Asientos no disponibles");
    assert!(!res_fallo.exito);
    assert_eq!(res_fallo.mensaje_error, "Asientos no disponibles");

    let mut asiento_reservado = Asiento::nuevo(2, 1, 2);
    asiento_reservado.estado = EstadoAsiento::ReservadoTemporal {
        cliente_id: 10,
        timestamp_expiracion: 1000,
    };
    assert!(!asiento_reservado.esta_libre());
}
