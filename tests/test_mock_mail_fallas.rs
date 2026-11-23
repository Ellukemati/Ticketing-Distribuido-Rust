//! Pruebas de la simulación de latencia y fallas del mock de mail.

use tp_besteffort::constantes::LATENCIA_MS_MAIL_DEFAULT;
use tp_besteffort::mocks::ConfiguracionMockMail;

/// Convierte literales a la lista de argumentos que recibe el binario (con el nombre al frente).
fn argumentos(flags: &[&str]) -> Vec<String> {
    std::iter::once("mock_mail")
        .chain(flags.iter().copied())
        .map(String::from)
        .collect()
}

#[test]
fn c1_sin_flags_el_mock_no_simula_fallas() {
    let config = ConfiguracionMockMail::default();

    assert_eq!(config.latencia_ms, LATENCIA_MS_MAIL_DEFAULT);
    assert_eq!(config.latencia_ms, 0);
    assert!(!config.forzar_error);
    assert_eq!(config.fallar_primeros, 0);

    let desde_args = ConfiguracionMockMail::desde_argumentos(&argumentos(&[]));
    assert_eq!(desde_args.latencia_ms, 0);
    assert!(!desde_args.forzar_error);
    assert_eq!(desde_args.fallar_primeros, 0);
}

#[test]
fn c2_los_flags_de_falla_se_parsean() {
    let config = ConfiguracionMockMail::desde_argumentos(&argumentos(&[
        "--latencia-ms",
        "200",
        "--forzar-error",
        "--fallar-primeros",
        "3",
    ]));

    assert_eq!(config.latencia_ms, 200);
    assert!(config.forzar_error);
    assert_eq!(config.fallar_primeros, 3);
}

#[test]
fn c2_los_flags_nuevos_conviven_con_puerto_y_log() {
    let config = ConfiguracionMockMail::desde_argumentos(&argumentos(&[
        "--puerto",
        "9999",
        "--fallar-primeros",
        "2",
        "--log",
        "logs/otro.log",
    ]));

    assert_eq!(config.puerto, 9999);
    assert_eq!(config.ruta_log, "logs/otro.log");
    assert_eq!(config.fallar_primeros, 2);
    assert!(!config.forzar_error);
}

#[test]
fn c3_un_valor_numerico_invalido_se_ignora() {
    let config = ConfiguracionMockMail::desde_argumentos(&argumentos(&[
        "--latencia-ms",
        "mucho",
        "--fallar-primeros",
        "-4",
    ]));

    assert_eq!(config.latencia_ms, LATENCIA_MS_MAIL_DEFAULT);
    assert_eq!(config.fallar_primeros, 0);
}

#[test]
fn c3_un_flag_con_valor_sin_valor_se_ignora() {
    let config = ConfiguracionMockMail::desde_argumentos(&argumentos(&["--fallar-primeros"]));

    assert_eq!(config.fallar_primeros, 0);
}
