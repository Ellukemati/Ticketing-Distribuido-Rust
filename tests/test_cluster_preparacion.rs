//! Pruebas del estado del cluster en anillo líder-seguidor.

use tp_besteffort::cluster::{EstadoCluster, NodoPar, RolNodo};

fn nodos_prueba() -> Vec<NodoPar> {
    vec![
        NodoPar::nuevo(1, "127.0.0.1", 8080, 8081),
        NodoPar::nuevo(2, "127.0.0.1", 8082, 8083),
        NodoPar::nuevo(3, "127.0.0.1", 8084, 8085),
    ]
}

fn ids(nodos: &[&NodoPar]) -> Vec<u32> {
    nodos.iter().map(|nodo| nodo.id).collect()
}

#[test]
fn test_estado_cluster_arranca_sin_lider_y_como_seguidor() {
    let nodos = nodos_prueba();

    for id in [1, 3] {
        let estado = EstadoCluster::nuevo(id, &nodos).expect("Crear estado");
        assert_eq!(estado.id_propio, id);
        assert_eq!(estado.rol, RolNodo::Seguidor);
        assert_eq!(estado.lider, None);
        assert_eq!(estado.ronda, 0);
        assert_eq!(estado.miembros.len(), 3);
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

#[test]
fn test_sucesor_sigue_orden_ascendente_y_da_la_vuelta() {
    let mut desordenados = nodos_prueba();
    desordenados.reverse();

    let sucesores: Vec<u32> = [1, 2, 3]
        .into_iter()
        .map(|id| {
            EstadoCluster::nuevo(id, &desordenados)
                .expect("Crear estado")
                .sucesor()
                .id
        })
        .collect();
    assert_eq!(sucesores, vec![2, 3, 1]);
}

#[test]
fn test_sucesor_de_nodo_unico_es_el_propio() {
    let unico = vec![NodoPar::nuevo(7, "127.0.0.1", 8080, 8081)];
    let estado = EstadoCluster::nuevo(7, &unico).expect("Crear estado");
    assert_eq!(estado.sucesor().id, 7);
    assert!(estado.orden_reintento().is_empty());
}

#[test]
fn test_orden_reintento_recorre_el_anillo_sin_incluir_al_propio() {
    let nodos = vec![
        NodoPar::nuevo(10, "127.0.0.1", 8080, 8081),
        NodoPar::nuevo(20, "127.0.0.1", 8082, 8083),
        NodoPar::nuevo(30, "127.0.0.1", 8084, 8085),
        NodoPar::nuevo(40, "127.0.0.1", 8086, 8087),
    ];

    let estado = EstadoCluster::nuevo(30, &nodos).expect("Crear estado");
    assert_eq!(ids(&estado.orden_reintento()), vec![40, 10, 20]);

    let estado = EstadoCluster::nuevo(10, &nodos).expect("Crear estado");
    assert_eq!(ids(&estado.orden_reintento()), vec![20, 30, 40]);
}

#[test]
fn test_aplicar_coordinador_actualiza_rol_y_direcciones() {
    let nodos = nodos_prueba();
    let mut lider = EstadoCluster::nuevo(3, &nodos).expect("Crear estado");
    let mut seguidor = EstadoCluster::nuevo(1, &nodos).expect("Crear estado");

    assert!(lider.aplicar_coordinador(1, 3, &[1, 2, 3]));
    assert!(seguidor.aplicar_coordinador(1, 3, &[1, 2, 3]));

    assert!(lider.es_lider());
    assert_eq!(seguidor.rol, RolNodo::Seguidor);
    assert_eq!(seguidor.lider, Some(3));
    assert_eq!(seguidor.ronda, 1);
    assert_eq!(
        seguidor.direccion_clientes_lider().as_deref(),
        Some("127.0.0.1:8084")
    );
    assert_eq!(
        lider.direccion_clientes_lider().as_deref(),
        Some("127.0.0.1:8084")
    );
}

#[test]
fn test_aplicar_coordinador_ignora_ronda_vieja_y_lider_desconocido() {
    let mut estado = EstadoCluster::nuevo(1, &nodos_prueba()).expect("Crear estado");
    assert_eq!(estado.direccion_clientes_lider(), None);

    assert!(estado.aplicar_coordinador(5, 3, &[1, 2, 3]));
    assert!(!estado.aplicar_coordinador(4, 1, &[1, 2, 3]));
    assert!(!estado.aplicar_coordinador(6, 9, &[1, 2, 3]));
    assert!(
        !estado.aplicar_coordinador(6, 1, &[2, 3]),
        "el líder anunciado tiene que estar en la vista"
    );

    assert_eq!(estado.lider, Some(3));
    assert_eq!(estado.ronda, 5);
    assert!(!estado.es_lider());
    assert_eq!(estado.ids_vivos(), vec![1, 2, 3]);

    assert!(estado.aplicar_coordinador(6, 1, &[1, 3, 3, 9]));
    assert!(estado.es_lider());
    assert_eq!(estado.ronda, 6);
    assert_eq!(estado.ids_vivos(), vec![1, 3]);
}

#[test]
fn test_ids_vivos_empieza_vacio_hasta_el_coordinador() {
    let mut estado = EstadoCluster::nuevo(1, &nodos_prueba()).expect("Crear estado");
    assert!(estado.ids_vivos().is_empty());
    assert!(estado.aplicar_coordinador(1, 2, &[2, 1]));
    assert_eq!(estado.ids_vivos(), vec![1, 2]);
    assert_ne!(estado.ids_vivos(), vec![1, 2, 3]);
}
