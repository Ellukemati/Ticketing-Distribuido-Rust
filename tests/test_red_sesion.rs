//! Pruebas del despacho entre una línea NDJSON y el motor de reservas.

use std::sync::Arc;
use tp_besteffort::dominio::MotorReservaMock;
use tp_besteffort::protocolo::RespuestaServidor;
use tp_besteffort::red::SesionCliente;

fn nueva_sesion() -> SesionCliente {
    SesionCliente::nuevo(Arc::new(MotorReservaMock::nuevo()))
}

fn procesar(sesion: &SesionCliente, linea: &str) -> RespuestaServidor {
    let respuesta_ndjson = sesion.procesar_linea(linea);
    serde_json::from_str(&respuesta_ndjson).expect("Respuesta NDJSON válida")
}

#[test]
fn test_sesion_sugiere_asientos() {
    let sesion = nueva_sesion();
    let respuesta = procesar(
        &sesion,
        r#"{"tipo":"SugerirAsientos","evento_id":1,"cantidad":4}"#,
    );

    assert_eq!(
        respuesta,
        RespuestaServidor::AsientosSugeridos(tp_besteffort::protocolo::SugerirResponseJson::nuevo(
            1,
            vec![1, 2, 3, 4]
        ))
    );
}

#[test]
fn test_sesion_reserva_y_devuelve_tickets() {
    let sesion = nueva_sesion();
    let respuesta = procesar(
        &sesion,
        r#"{"tipo":"ReservarAsientos","evento_id":1,"asientos":[1,2],"cliente_id":42}"#,
    );

    assert_eq!(
        respuesta,
        RespuestaServidor::ResultadoReserva(
            tp_besteffort::protocolo::ReservarResponseJson::exitosa(
                "TX-1-P1",
                vec!["EV1-S1-P1".into(), "EV1-S2-P1".into()],
            )
        )
    );
}

#[test]
fn test_sesion_rechaza_reserva_de_asiento_ya_vendido() {
    let sesion = nueva_sesion();
    let primera = r#"{"tipo":"ReservarAsientos","evento_id":1,"asientos":[1],"cliente_id":42}"#;
    let segunda = r#"{"tipo":"ReservarAsientos","evento_id":1,"asientos":[1],"cliente_id":43}"#;
    let _ = procesar(&sesion, primera);
    let respuesta = procesar(&sesion, segunda);

    assert_eq!(
        respuesta,
        RespuestaServidor::ResultadoReserva(
            tp_besteffort::protocolo::ReservarResponseJson::fallida(
                "El asiento #1 ya no se encuentra libre"
            )
        )
    );
}

#[test]
fn test_sesion_consume_ticket_en_un_solo_molinete() {
    let sesion = nueva_sesion();
    let _ = procesar(
        &sesion,
        r#"{"tipo":"ReservarAsientos","evento_id":1,"asientos":[1],"cliente_id":42}"#,
    );
    let ingreso =
        r#"{"tipo":"ValidarIngreso","evento_id":1,"ticket_id":"EV1-S1-P1","molinete_id":1}"#;

    let primer_intento = procesar(&sesion, ingreso);
    let segundo_intento = procesar(&sesion, ingreso);

    assert_eq!(
        primer_intento,
        RespuestaServidor::ResultadoIngreso(
            tp_besteffort::protocolo::IngresoResponseJson::concedido()
        )
    );
    assert_eq!(
        segundo_intento,
        RespuestaServidor::ResultadoIngreso(
            tp_besteffort::protocolo::IngresoResponseJson::denegado(
                "Ticket inválido, de otro evento o ya utilizado"
            )
        )
    );
}

#[test]
fn test_sesion_devuelve_error_para_json_invalido_y_error_del_motor() {
    let sesion = nueva_sesion();

    let json_invalido = procesar(&sesion, "{");
    assert!(matches!(json_invalido, RespuestaServidor::Error { .. }));

    let evento_inexistente = procesar(
        &sesion,
        r#"{"tipo":"SugerirAsientos","evento_id":99,"cantidad":2}"#,
    );
    assert_eq!(
        evento_inexistente,
        RespuestaServidor::error("El evento #99 no existe")
    );
}
