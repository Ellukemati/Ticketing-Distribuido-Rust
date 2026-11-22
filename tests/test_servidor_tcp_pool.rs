//! Pruebas de integración del servidor TCP atendido por ThreadPool.

use std::io::{BufRead, BufReader, Write};
use std::net::TcpStream;
use std::sync::Arc;
use std::thread;
use std::time::Duration;
use tp_besteffort::constantes::MAX_BYTES_LINEA_SOLICITUD;
use tp_besteffort::dominio::MotorReservaMock;
use tp_besteffort::protocolo::RespuestaServidor;
use tp_besteffort::red::{ServidorTcpPool, SesionCliente};

fn iniciar_servidor() -> std::net::SocketAddr {
    let motor = Arc::new(MotorReservaMock::nuevo());
    let sesion = Arc::new(SesionCliente::nuevo(motor));
    let servidor = ServidorTcpPool::nuevo("127.0.0.1:0", 2, sesion).expect("Crear servidor");
    let direccion = servidor.direccion_local().expect("Dirección local");

    let _ = thread::spawn(move || {
        let _ = servidor.servir();
    });

    direccion
}

fn leer_respuesta(lector: &mut BufReader<TcpStream>) -> RespuestaServidor {
    let mut linea = String::new();
    lector.read_line(&mut linea).expect("Leer respuesta TCP");
    serde_json::from_str(&linea).expect("Deserializar respuesta")
}

#[test]
fn test_servidor_pool_atiende_varias_solicitudes_en_la_misma_conexion() {
    let direccion = iniciar_servidor();
    let mut cliente = TcpStream::connect(direccion).expect("Conectar cliente");
    cliente
        .set_read_timeout(Some(Duration::from_secs(2)))
        .expect("Configurar timeout");
    let mut lector = BufReader::new(cliente.try_clone().expect("Clonar cliente"));

    cliente
        .write_all(b"{\"tipo\":\"SugerirAsientos\",\"evento_id\":1,\"cantidad\":2}\n")
        .expect("Enviar sugerencia");
    assert!(matches!(
        leer_respuesta(&mut lector),
        RespuestaServidor::AsientosSugeridos(_)
    ));

    cliente
        .write_all(
            b"{\"tipo\":\"ReservarAsientos\",\"evento_id\":1,\"asientos\":[1],\"cliente_id\":7}\n",
        )
        .expect("Enviar reserva");
    assert!(matches!(
        leer_respuesta(&mut lector),
        RespuestaServidor::ResultadoReserva(_)
    ));
}

#[test]
fn test_servidor_pool_deja_de_servir_al_detenerlo() {
    let motor = Arc::new(MotorReservaMock::nuevo());
    let sesion = Arc::new(SesionCliente::nuevo(motor));
    let servidor =
        Arc::new(ServidorTcpPool::nuevo("0.0.0.0:0", 1, sesion).expect("Crear servidor"));
    let hilo = {
        let servidor = Arc::clone(&servidor);
        thread::spawn(move || servidor.servir())
    };

    servidor.detener().expect("Detener servidor");
    hilo.join()
        .expect("El hilo de servir no entró en pánico")
        .expect("servir termina sin error");
}

#[test]
fn test_servidor_pool_descarta_lineas_que_exceden_el_limite() {
    let direccion = iniciar_servidor();
    let mut cliente = TcpStream::connect(direccion).expect("Conectar cliente");
    cliente
        .set_read_timeout(Some(Duration::from_secs(2)))
        .expect("Configurar timeout");
    let mut lector = BufReader::new(cliente.try_clone().expect("Clonar cliente"));
    let mut solicitud_larga = vec![b'a'; MAX_BYTES_LINEA_SOLICITUD + 1];
    solicitud_larga.push(b'\n');

    cliente
        .write_all(&solicitud_larga)
        .expect("Enviar solicitud larga");
    assert!(matches!(
        leer_respuesta(&mut lector),
        RespuestaServidor::Error { .. }
    ));

    cliente
        .write_all(b"{\"tipo\":\"SugerirAsientos\",\"evento_id\":1,\"cantidad\":1}\n")
        .expect("Enviar solicitud válida");
    assert!(matches!(
        leer_respuesta(&mut lector),
        RespuestaServidor::AsientosSugeridos(_)
    ));
}
