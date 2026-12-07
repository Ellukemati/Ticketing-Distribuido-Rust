//! Servidores reales en el proceso de pruebas, para probar clientes TCP sin levantar un binario.

use std::net::{SocketAddr, TcpListener};
use std::sync::{mpsc, Arc, RwLock};
use std::thread;
use tp_besteffort::cluster::{EstadoCluster, NodoPar};
use tp_besteffort::red::{ServidorTcpAsync, SesionCliente};

/// Levanta un servidor asíncrono con la sesión dada y devuelve su dirección.
///
/// El servidor corre en un hilo propio con su runtime de Tokio, hasta que termina el proceso
/// de pruebas: los tests son síncronos, como los clientes que se prueban.
pub fn servir(sesion: SesionCliente) -> SocketAddr {
    servir_compartida(Arc::new(sesion))
}

/// Igual que [`servir`], para una sesión que el test también usa por su lado.
pub fn servir_compartida(sesion: Arc<SesionCliente>) -> SocketAddr {
    let (direccion, recibir) = mpsc::channel();
    thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .enable_io()
            .enable_time()
            .build()
            .expect("crear el runtime");
        runtime.block_on(async move {
            let servidor = ServidorTcpAsync::nuevo("127.0.0.1:0", sesion)
                .await
                .expect("crear el servidor");
            let local = servidor.direccion_local().expect("dirección local");
            direccion.send(local).expect("avisar la dirección");
            let _ = servidor.servir().await;
        });
    });
    recibir.recv().expect("dirección del servidor")
}

/// Dirección en la que no escucha nadie.
pub fn direccion_cerrada() -> SocketAddr {
    let oyente = TcpListener::bind("127.0.0.1:0").expect("puerto libre");
    oyente.local_addr().expect("dirección local")
}

/// Estado de cluster de un nodo réplica (el 1) que conoce, o no, a su líder, el nodo 3.
///
/// El líder, si se indica, atiende clientes en `puerto_lider`.
pub fn estado_de_replica(puerto_lider: Option<u16>) -> Arc<RwLock<EstadoCluster>> {
    let nodos = [
        NodoPar::nuevo(1, "127.0.0.1", 1, 0),
        NodoPar::nuevo(3, "127.0.0.1", puerto_lider.unwrap_or(3), 0),
    ];
    let mut estado = EstadoCluster::nuevo(1, &nodos).expect("cluster");
    if puerto_lider.is_some() {
        assert!(estado.aplicar_coordinador(1, 3, &[1, 3]));
    }
    Arc::new(RwLock::new(estado))
}

/// Estado de cluster del nodo 3, que es el líder y se reconoce a sí mismo.
pub fn estado_de_lider() -> Arc<RwLock<EstadoCluster>> {
    let nodos = [
        NodoPar::nuevo(1, "127.0.0.1", 1, 0),
        NodoPar::nuevo(3, "127.0.0.1", 3, 0),
    ];
    let mut estado = EstadoCluster::nuevo(3, &nodos).expect("cluster");
    assert!(estado.aplicar_coordinador(1, 3, &[1, 3]));
    Arc::new(RwLock::new(estado))
}
