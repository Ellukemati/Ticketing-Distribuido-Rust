//! Pruebas de los sobres NDJSON discriminados por `tipo` entre clientes y nodo backend.

use serde_json::{json, Value};
use tp_besteffort::protocolo::{
    IngresoRequestJson, IngresoResponseJson, ReservarRequestJson, ReservarResponseJson,
    RespuestaServidor, SolicitudCliente, SugerirRequestJson, SugerirResponseJson,
};

fn como_valor<T: serde::Serialize>(mensaje: &T) -> Value {
    serde_json::to_value(mensaje).expect("Serializar")
}

#[test]
fn test_solicitud_sugerir_formato_plano_con_tipo() {
    let solicitud = SolicitudCliente::SugerirAsientos(SugerirRequestJson::nuevo(1, 3));
    assert_eq!(
        como_valor(&solicitud),
        json!({"tipo": "SugerirAsientos", "evento_id": 1, "cantidad": 3})
    );
}

#[test]
fn test_solicitud_reservar_formato_plano_con_tipo() {
    let solicitud =
        SolicitudCliente::ReservarAsientos(ReservarRequestJson::nuevo(2, vec![20, 21], 42));
    assert_eq!(
        como_valor(&solicitud),
        json!({"tipo": "ReservarAsientos", "evento_id": 2, "asientos": [20, 21], "cliente_id": 42})
    );
}

#[test]
fn test_solicitud_validar_ingreso_formato_plano_con_tipo() {
    let solicitud =
        SolicitudCliente::ValidarIngreso(IngresoRequestJson::nuevo(1, "EV1-S3-CLI42", 7));
    assert_eq!(
        como_valor(&solicitud),
        json!({"tipo": "ValidarIngreso", "evento_id": 1, "ticket_id": "EV1-S3-CLI42", "molinete_id": 7})
    );
}

#[test]
fn test_roundtrip_solicitudes_como_linea_ndjson() {
    let solicitudes = vec![
        SolicitudCliente::SugerirAsientos(SugerirRequestJson::nuevo(1, 4)),
        SolicitudCliente::ReservarAsientos(ReservarRequestJson::nuevo(1, vec![1, 2], 9)),
        SolicitudCliente::ValidarIngreso(IngresoRequestJson::nuevo(1, "TK-1", 2)),
    ];
    for solicitud in solicitudes {
        let linea = serde_json::to_string(&solicitud).expect("Serializar");
        assert!(!linea.contains('\n'));
        let decodificada: SolicitudCliente = serde_json::from_str(&linea).expect("Deserializar");
        assert_eq!(solicitud, decodificada);
    }
}

#[test]
fn test_solicitud_sin_tipo_o_desconocida_es_rechazada() {
    let sin_tipo = r#"{"evento_id": 1, "cantidad": 3}"#;
    assert!(serde_json::from_str::<SolicitudCliente>(sin_tipo).is_err());

    let tipo_desconocido = r#"{"tipo": "ComprarEntradas"}"#;
    assert!(serde_json::from_str::<SolicitudCliente>(tipo_desconocido).is_err());

    let campos_faltantes = r#"{"tipo": "ReservarAsientos", "evento_id": 1}"#;
    assert!(serde_json::from_str::<SolicitudCliente>(campos_faltantes).is_err());
}

#[test]
fn test_respuestas_formato_plano_con_tipo() {
    let sugerencia =
        RespuestaServidor::AsientosSugeridos(SugerirResponseJson::nuevo(1, vec![1, 2, 3]));
    assert_eq!(
        como_valor(&sugerencia),
        json!({"tipo": "AsientosSugeridos", "evento_id": 1, "asientos_sugeridos": [1, 2, 3]})
    );

    let ingreso = RespuestaServidor::ResultadoIngreso(IngresoResponseJson::concedido());
    assert_eq!(
        como_valor(&ingreso),
        json!({"tipo": "ResultadoIngreso", "permitido": true, "motivo": "Acceso autorizado"})
    );

    let error = RespuestaServidor::error("JSON inválido");
    assert_eq!(
        como_valor(&error),
        json!({"tipo": "Error", "mensaje": "JSON inválido"})
    );

    let redireccion = RespuestaServidor::no_soy_lider(Some(3), Some("127.0.0.1:8084".into()));
    assert_eq!(
        como_valor(&redireccion),
        json!({"tipo": "NoSoyLider", "lider_id": 3, "direccion": "127.0.0.1:8084"})
    );

    let sin_lider = RespuestaServidor::no_soy_lider(None, None);
    assert_eq!(
        como_valor(&sin_lider),
        json!({"tipo": "NoSoyLider", "lider_id": null, "direccion": null})
    );
}

#[test]
fn test_roundtrip_respuestas() {
    let respuestas = vec![
        RespuestaServidor::AsientosSugeridos(SugerirResponseJson::nuevo(1, vec![5, 6])),
        RespuestaServidor::ResultadoReserva(ReservarResponseJson::exitosa(
            "TX-1",
            vec!["TK-1".into()],
        )),
        RespuestaServidor::ResultadoReserva(ReservarResponseJson::fallida("Asiento ocupado")),
        RespuestaServidor::ResultadoIngreso(IngresoResponseJson::denegado("Ticket ya utilizado")),
        RespuestaServidor::no_soy_lider(Some(2), Some("127.0.0.1:8082".into())),
        RespuestaServidor::no_soy_lider(None, None),
        RespuestaServidor::error("Evento #9 no encontrado"),
    ];
    for respuesta in respuestas {
        let linea = serde_json::to_string(&respuesta).expect("Serializar");
        let decodificada: RespuestaServidor = serde_json::from_str(&linea).expect("Deserializar");
        assert_eq!(respuesta, decodificada);
    }
}
