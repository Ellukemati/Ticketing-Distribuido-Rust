//! Pruebas del email opcional en el pedido de compra y en el protocolo del cliente.

use tp_besteffort::compra::SolicitudCompra;
use tp_besteffort::protocolo::{ReservarRequestJson, SolicitudCliente};

const EMAIL: &str = "hincha@fiuba.ar";

#[test]
fn un_json_sin_email_deserializa_con_none() {
    let json = r#"{"evento_id":1,"asientos":[1,2],"cliente_id":9}"#;

    let solicitud: ReservarRequestJson = serde_json::from_str(json).expect("JSON válido");

    assert_eq!(solicitud.email, None);
    assert_eq!(solicitud.asientos, vec![1, 2]);
}

#[test]
fn un_json_con_email_lo_conserva() {
    let json = r#"{"evento_id":1,"asientos":[1,2],"cliente_id":9,"email":"hincha@fiuba.ar"}"#;

    let solicitud: ReservarRequestJson = serde_json::from_str(json).expect("JSON válido");

    assert_eq!(solicitud.email.as_deref(), Some(EMAIL));
}

#[test]
fn el_email_sobrevive_a_la_ida_y_vuelta() {
    let original = ReservarRequestJson::nuevo(1, vec![3, 4], 9).con_email(EMAIL);

    let json = serde_json::to_string(&original).expect("serializar");
    let vuelta: ReservarRequestJson = serde_json::from_str(&json).expect("deserializar");

    assert_eq!(vuelta, original);
}

#[test]
fn sin_email_el_campo_no_aparece_al_serializar() {
    let solicitud = ReservarRequestJson::nuevo(1, vec![3, 4], 9);

    let json = serde_json::to_string(&solicitud).expect("serializar");

    assert!(!json.contains("email"), "json: {json}");
}

#[test]
fn nuevo_no_trae_email_y_con_email_lo_agrega() {
    let sin_email = ReservarRequestJson::nuevo(1, vec![3], 9);
    assert_eq!(sin_email.email, None);

    let con_email = sin_email.con_email(EMAIL);
    assert_eq!(con_email.email.as_deref(), Some(EMAIL));
    assert_eq!(con_email.evento_id, 1);
    assert_eq!(con_email.asientos, vec![3]);
    assert_eq!(con_email.cliente_id, 9);
}

#[test]
fn el_sobre_del_cliente_acepta_el_email() {
    let json = r#"{"tipo":"ReservarAsientos","evento_id":1,"asientos":[5],"cliente_id":9,"email":"hincha@fiuba.ar"}"#;

    let solicitud: SolicitudCliente = serde_json::from_str(json).expect("JSON válido");

    match solicitud {
        SolicitudCliente::ReservarAsientos(reserva) => {
            assert_eq!(reserva.email.as_deref(), Some(EMAIL));
        }
        otra => panic!("se esperaba ReservarAsientos y llegó {otra:?}"),
    }
}

#[test]
fn la_solicitud_de_compra_no_trae_email_por_defecto() {
    let solicitud = SolicitudCompra::nuevo(7, 1, vec![3, 4], 9, 2000);

    assert_eq!(solicitud.email, None);
}

#[test]
fn la_solicitud_de_compra_acepta_un_email() {
    let solicitud = SolicitudCompra::nuevo(7, 1, vec![3, 4], 9, 2000).con_email(EMAIL);

    assert_eq!(solicitud.email.as_deref(), Some(EMAIL));
    assert_eq!(solicitud.pedido, 7);
    assert_eq!(solicitud.monto, 2000);
}
