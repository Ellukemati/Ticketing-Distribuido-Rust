//! Pruebas del estado inicial del cluster líder-seguidor.

use tp_besteffort::cluster::{EstadoCluster, NodoPar, RolNodo};

fn nodos_prueba() -> Vec<NodoPar> {
    vec![
        NodoPar::nuevo(1, "127.0.0.1", 8080, 8081),
        NodoPar::nuevo(2, "127.0.0.1", 8082, 8083),
        NodoPar::nuevo(3, "127.0.0.1", 8084, 8085),
    ]
}

#[test]
fn test_estado_cluster_arranca_sin_lider_y_con_rol_pasivo() {
    let nodos = nodos_prueba();

    for id in [1, 3] {
        let estado = EstadoCluster::nuevo(id, &nodos).expect("Crear estado");
        assert_eq!(estado.id_propio, id);
        assert_eq!(estado.rol, RolNodo::Replica);
        assert_eq!(estado.lider, None);
        assert!(!estado.es_lider());
    }
}

#[test]
fn test_estado_cluster_rechaza_nodo_local_ausente_o_ids_duplicados() {
    let ausente = EstadoCluster::nuevo(4, &nodos_prueba()).expect_err("Nodo ausente");
    assert!(ausente.contains("no figura"));

    let duplicados = vec![
        NodoPar::nuevo(1, "127.0.0.1", 8080, 8081),
        NodoPar::nuevo(1, "127.0.0.1", 8082, 8083),
    ];
    let error = EstadoCluster::nuevo(1, &duplicados).expect_err("IDs duplicados");
    assert!(error.contains("más de una vez"));

    let vacio = EstadoCluster::nuevo(1, &[]).expect_err("Sin nodos");
    assert!(vacio.contains("sin nodos"));
}
