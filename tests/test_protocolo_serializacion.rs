//! Pruebas de serialización y deserialización para NDJSON y Protobuf.

use prost::Message;
use tp_besteffort::protocolo::proto::{
    IngresoRequestProto, IngresoResponseProto, ReservarRequestProto, ReservarResponseProto,
    SugerirRequestProto, SugerirResponseProto,
};
use tp_besteffort::protocolo::{
    IngresoRequestJson, IngresoResponseJson, ReservarRequestJson, ReservarResponseJson,
    SugerirRequestJson, SugerirResponseJson,
};

#[test]
fn test_roundtrip_sugerir_json() {
    let req = SugerirRequestJson::nuevo(1, 4);
    let serializado = serde_json::to_string(&req).expect("Serializar");
    let deserializado: SugerirRequestJson =
        serde_json::from_str(&serializado).expect("Deserializar");
    assert_eq!(req, deserializado);

    let resp = SugerirResponseJson::nuevo(1, vec![1, 2, 3, 4]);
    let ser_resp = serde_json::to_string(&resp).expect("Serializar");
    let deser_resp: SugerirResponseJson = serde_json::from_str(&ser_resp).expect("Deserializar");
    assert_eq!(resp, deser_resp);
}

#[test]
fn test_roundtrip_sugerir_proto() {
    let req = SugerirRequestProto::nuevo(1, 4);
    let mut buf = Vec::new();
    req.encode(&mut buf).expect("Encode");
    let decoded = SugerirRequestProto::decode(&buf[..]).expect("Decode");
    assert_eq!(req, decoded);

    let resp = SugerirResponseProto::nuevo(1, vec![1, 2, 3, 4]);
    let mut buf_resp = Vec::new();
    resp.encode(&mut buf_resp).expect("Encode");
    let decoded_resp = SugerirResponseProto::decode(&buf_resp[..]).expect("Decode");
    assert_eq!(resp, decoded_resp);
}

#[test]
fn test_roundtrip_reservar_json_y_proto() {
    let req_j = ReservarRequestJson::nuevo(5, vec![10, 11], 99);
    let s_j = serde_json::to_string(&req_j).unwrap();
    let d_j: ReservarRequestJson = serde_json::from_str(&s_j).unwrap();
    assert_eq!(req_j, d_j);

    let req_p = ReservarRequestProto::nuevo(5, vec![10, 11], 99);
    let mut b_p = Vec::new();
    req_p.encode(&mut b_p).unwrap();
    let d_p = ReservarRequestProto::decode(&b_p[..]).unwrap();
    assert_eq!(req_p, d_p);

    let resp_j = ReservarResponseJson::exitosa("TX-123", vec!["TK-1".into(), "TK-2".into()]);
    let s_resp_j = serde_json::to_string(&resp_j).unwrap();
    let d_resp_j: ReservarResponseJson = serde_json::from_str(&s_resp_j).unwrap();
    assert_eq!(resp_j, d_resp_j);

    let resp_p = ReservarResponseProto::exitosa("TX-123", vec!["TK-1".into(), "TK-2".into()]);
    let mut b_resp_p = Vec::new();
    resp_p.encode(&mut b_resp_p).unwrap();
    let d_resp_p = ReservarResponseProto::decode(&b_resp_p[..]).unwrap();
    assert_eq!(resp_p, d_resp_p);
}

#[test]
fn test_roundtrip_ingreso_json_y_proto() {
    let req_j = IngresoRequestJson::nuevo(1, "QR-9999", 3);
    let s_j = serde_json::to_string(&req_j).unwrap();
    let d_j: IngresoRequestJson = serde_json::from_str(&s_j).unwrap();
    assert_eq!(req_j, d_j);

    let req_p = IngresoRequestProto::nuevo(1, "QR-9999", 3);
    let mut b_p = Vec::new();
    req_p.encode(&mut b_p).unwrap();
    let d_p = IngresoRequestProto::decode(&b_p[..]).unwrap();
    assert_eq!(req_p, d_p);

    let resp_j = IngresoResponseJson::concedido();
    let s_resp_j = serde_json::to_string(&resp_j).unwrap();
    let d_resp_j: IngresoResponseJson = serde_json::from_str(&s_resp_j).unwrap();
    assert_eq!(resp_j, d_resp_j);

    let resp_p = IngresoResponseProto::concedido();
    let mut b_resp_p = Vec::new();
    resp_p.encode(&mut b_resp_p).unwrap();
    let d_resp_p = IngresoResponseProto::decode(&b_resp_p[..]).unwrap();
    assert_eq!(resp_p, d_resp_p);
}
