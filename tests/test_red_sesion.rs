//! Pruebas del despacho entre una línea NDJSON y el motor de reservas.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, RwLock};
use tp_besteffort::cluster::{EstadoCluster, NodoPar};
use tp_besteffort::concurrencia::MotorMutex;
use tp_besteffort::constantes::{
    EVENTO_DEFAULT_ASIENTOS_POR_FILA, EVENTO_DEFAULT_FILAS, EVENTO_DEFAULT_ID,
    EVENTO_DEFAULT_NOMBRE,
};
use tp_besteffort::dominio::Evento;
use tp_besteffort::protocolo::RespuestaServidor;
use tp_besteffort::red::SesionCliente;

fn nueva_sesion() -> SesionCliente {
    let evento = Evento::nuevo(
        EVENTO_DEFAULT_ID,
        EVENTO_DEFAULT_NOMBRE,
        EVENTO_DEFAULT_FILAS,
        EVENTO_DEFAULT_ASIENTOS_POR_FILA,
    )
    .expect("Evento por defecto válido");
    SesionCliente::nuevo(Arc::new(MotorMutex::nuevo(vec![evento])))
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

const SUGERIR: &str = r#"{"tipo":"SugerirAsientos","evento_id":1,"cantidad":2}"#;
const RESERVAR: &str =
    r#"{"tipo":"ReservarAsientos","evento_id":1,"asientos":[1],"cliente_id":42}"#;

/// Estado de cluster de tres nodos visto desde `id_propio`, con el líder anunciado
/// en la ronda 1 si se indica.
fn estado_cluster(id_propio: u32, lider: Option<u32>) -> Arc<RwLock<EstadoCluster>> {
    let nodos = vec![
        NodoPar::nuevo(1, "127.0.0.1", 8080, 8081),
        NodoPar::nuevo(2, "127.0.0.1", 8082, 8083),
        NodoPar::nuevo(3, "127.0.0.1", 8084, 8085),
    ];
    let mut estado = EstadoCluster::nuevo(id_propio, &nodos).expect("Crear estado");
    if let Some(lider) = lider {
        assert!(estado.aplicar_coordinador(1, lider, &[1, 2, 3]));
    }
    Arc::new(RwLock::new(estado))
}

#[test]
fn test_seguidor_sirve_lecturas_y_redirige_escrituras_al_lider() {
    let estado = estado_cluster(1, Some(3));
    let sesion = nueva_sesion().con_cluster(Arc::clone(&estado));

    // Las consultas de solo lectura se atienden localmente en el Follower.
    assert!(matches!(
        procesar(&sesion, SUGERIR),
        RespuestaServidor::AsientosSugeridos(_)
    ));
    assert!(matches!(
        procesar(&sesion, r#"{"tipo":"ListarEventos"}"#),
        RespuestaServidor::EventosListados(_)
    ));

    // Las escrituras y analytics se redirigen al Líder.
    let esperado = RespuestaServidor::no_soy_lider(Some(3), Some("127.0.0.1:8084".into()));
    assert_eq!(procesar(&sesion, RESERVAR), esperado);
    assert_eq!(
        procesar(&sesion, r#"{"tipo":"ConsultarAnalytics"}"#),
        esperado
    );

    assert!(estado
        .write()
        .expect("Lock")
        .aplicar_coordinador(2, 1, &[1, 2, 3]));
    assert!(matches!(
        procesar(&sesion, RESERVAR),
        RespuestaServidor::ResultadoReserva(respuesta) if respuesta.exito
    ));
}

#[test]
fn test_seguidor_sin_lider_conocido_redirige_escrituras_sin_destino() {
    let sesion = nueva_sesion().con_cluster(estado_cluster(1, None));
    assert_eq!(
        procesar(&sesion, RESERVAR),
        RespuestaServidor::no_soy_lider(None, None)
    );
}

#[test]
fn test_barrera_de_promocion_rechaza_escrituras_mientras_sincroniza() {
    let promoviendo = Arc::new(AtomicUsize::new(1));
    let sesion = nueva_sesion()
        .con_cluster(estado_cluster(3, Some(3)))
        .con_promoviendo(Arc::clone(&promoviendo));

    // Mientras promueve, el nuevo Líder devuelve NoSoyLider (sin dirección) a escrituras.
    assert_eq!(
        procesar(&sesion, RESERVAR),
        RespuestaServidor::no_soy_lider(Some(3), None)
    );
    // Una vez completado el catch-up de promoción, acepta escrituras normalmente.
    promoviendo.fetch_sub(1, Ordering::AcqRel);
    assert!(matches!(
        procesar(&sesion, RESERVAR),
        RespuestaServidor::ResultadoReserva(respuesta) if respuesta.exito
    ));
}

#[test]
fn test_lider_procesa_las_peticiones() {
    let sesion = nueva_sesion().con_cluster(estado_cluster(3, Some(3)));
    assert!(matches!(
        procesar(&sesion, SUGERIR),
        RespuestaServidor::AsientosSugeridos(_)
    ));
}

#[test]
fn test_no_soy_lider_se_serializa_con_tipo_y_campos_planos() {
    let sesion = nueva_sesion().con_cluster(estado_cluster(1, Some(3)));
    assert_eq!(
        sesion.procesar_linea(RESERVAR),
        r#"{"tipo":"NoSoyLider","lider_id":3,"direccion":"127.0.0.1:8084"}"#
    );
}
