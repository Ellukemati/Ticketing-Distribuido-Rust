//! Pruebas de la preparación estática del cluster líder-seguidor.

use std::sync::{Arc, RwLock};
use tp_besteffort::cluster::{EstadoCluster, NodoPar, RolNodo};
use tp_besteffort::dominio::MotorReservaMock;
use tp_besteffort::protocolo::RespuestaServidor;
use tp_besteffort::red::SesionCliente;

fn nodos_prueba() -> Vec<NodoPar> {
    vec![
        NodoPar::nuevo(1, "127.0.0.1", 8080, 8081),
        NodoPar::nuevo(2, "127.0.0.1", 8082, 8083),
        NodoPar::nuevo(3, "127.0.0.1", 8084, 8085),
    ]
}

#[test]
fn test_lider_estatico_es_el_nodo_con_mayor_id() {
    let nodos = nodos_prueba();
    let replica = EstadoCluster::nuevo_estatico(1, &nodos).expect("Crear réplica");
    let lider = EstadoCluster::nuevo_estatico(3, &nodos).expect("Crear líder");

    assert_eq!(replica.rol, RolNodo::Replica);
    assert_eq!(replica.lider.id, 3);
    assert_eq!(replica.lider.direccion_clientes(), "127.0.0.1:8084");
    assert_eq!(lider.rol, RolNodo::Lider);
    assert!(lider.es_lider());
}

#[test]
fn test_sesion_replica_indica_la_direccion_del_lider() {
    let estado = EstadoCluster::nuevo_estatico(1, &nodos_prueba()).expect("Crear estado");
    let sesion = SesionCliente::con_cluster(
        Arc::new(MotorReservaMock::nuevo()),
        Arc::new(RwLock::new(estado)),
    );

    let respuesta = sesion.procesar_solicitud(
        serde_json::from_str(r#"{"tipo":"SugerirAsientos","evento_id":1,"cantidad":1}"#)
            .expect("Deserializar solicitud"),
    );

    assert_eq!(
        respuesta,
        RespuestaServidor::no_soy_lider(3, "127.0.0.1:8084")
    );
}

#[test]
fn test_sesion_lider_procesa_solicitudes() {
    let estado = EstadoCluster::nuevo_estatico(3, &nodos_prueba()).expect("Crear estado");
    let sesion = SesionCliente::con_cluster(
        Arc::new(MotorReservaMock::nuevo()),
        Arc::new(RwLock::new(estado)),
    );

    let respuesta = sesion.procesar_solicitud(
        serde_json::from_str(r#"{"tipo":"SugerirAsientos","evento_id":1,"cantidad":1}"#)
            .expect("Deserializar solicitud"),
    );

    assert!(matches!(respuesta, RespuestaServidor::AsientosSugeridos(_)));
}

#[test]
fn test_estado_cluster_rechaza_nodo_local_ausente_o_ids_duplicados() {
    let ausente = EstadoCluster::nuevo_estatico(4, &nodos_prueba()).expect_err("Nodo ausente");
    assert!(ausente.contains("no figura"));

    let duplicados = vec![
        NodoPar::nuevo(1, "127.0.0.1", 8080, 8081),
        NodoPar::nuevo(1, "127.0.0.1", 8082, 8083),
    ];
    let error = EstadoCluster::nuevo_estatico(1, &duplicados).expect_err("IDs duplicados");
    assert!(error.contains("más de una vez"));
}
