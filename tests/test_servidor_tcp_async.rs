//! Pruebas de integración del servidor TCP asíncrono con Tokio.

use std::sync::Arc;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;
use tp_besteffort::concurrencia::MotorMutex;
use tp_besteffort::constantes::{
    EVENTO_DEFAULT_ASIENTOS_POR_FILA, EVENTO_DEFAULT_FILAS, EVENTO_DEFAULT_ID,
    EVENTO_DEFAULT_NOMBRE, MAX_BYTES_LINEA_SOLICITUD,
};
use tp_besteffort::dominio::Evento;
use tp_besteffort::protocolo::RespuestaServidor;
use tp_besteffort::red::{ServidorTcpAsync, SesionCliente};

fn nuevo_motor() -> Arc<MotorMutex> {
    let evento = Evento::nuevo(
        EVENTO_DEFAULT_ID,
        EVENTO_DEFAULT_NOMBRE,
        EVENTO_DEFAULT_FILAS,
        EVENTO_DEFAULT_ASIENTOS_POR_FILA,
    )
    .expect("Evento por defecto válido");
    Arc::new(MotorMutex::nuevo(vec![evento]))
}

async fn iniciar_servidor() -> std::net::SocketAddr {
    let sesion = Arc::new(SesionCliente::nuevo(nuevo_motor()));
    let servidor = ServidorTcpAsync::nuevo("127.0.0.1:0", sesion)
        .await
        .expect("Crear servidor");
    let direccion = servidor.direccion_local().expect("Dirección local");

    tokio::spawn(async move {
        let _ = servidor.servir().await;
    });

    direccion
}

async fn leer_respuesta(
    lector: &mut BufReader<tokio::net::tcp::OwnedReadHalf>,
) -> RespuestaServidor {
    let mut linea = String::new();
    lector
        .read_line(&mut linea)
        .await
        .expect("Leer respuesta TCP");
    serde_json::from_str(&linea).expect("Deserializar respuesta")
}

#[tokio::test]
async fn test_servidor_async_atiende_varias_solicitudes_en_la_misma_conexion() {
    let direccion = iniciar_servidor().await;
    let cliente = TcpStream::connect(direccion)
        .await
        .expect("Conectar cliente");
    let (lectura, mut escritura) = cliente.into_split();
    let mut lector = BufReader::new(lectura);

    escritura
        .write_all(b"{\"tipo\":\"SugerirAsientos\",\"evento_id\":1,\"cantidad\":2}\n")
        .await
        .expect("Enviar sugerencia");
    assert!(matches!(
        leer_respuesta(&mut lector).await,
        RespuestaServidor::AsientosSugeridos(_)
    ));

    escritura
        .write_all(
            b"{\"tipo\":\"ReservarAsientos\",\"evento_id\":1,\"asientos\":[1],\"cliente_id\":7}\n",
        )
        .await
        .expect("Enviar reserva");
    assert!(matches!(
        leer_respuesta(&mut lector).await,
        RespuestaServidor::ResultadoReserva(_)
    ));
}

#[tokio::test]
async fn test_servidor_async_deja_de_servir_al_detenerlo() {
    let sesion = Arc::new(SesionCliente::nuevo(nuevo_motor()));
    let servidor = Arc::new(
        ServidorTcpAsync::nuevo("0.0.0.0:0", sesion)
            .await
            .expect("Crear servidor"),
    );
    let tarea = {
        let servidor = Arc::clone(&servidor);
        tokio::spawn(async move { servidor.servir().await })
    };

    servidor.detener();
    tarea
        .await
        .expect("La tarea de servir no entró en pánico")
        .expect("servir termina sin error");
}

#[tokio::test]
async fn test_servidor_async_detenido_antes_de_servir_termina_en_el_acto() {
    let sesion = Arc::new(SesionCliente::nuevo(nuevo_motor()));
    let servidor = ServidorTcpAsync::nuevo("127.0.0.1:0", sesion)
        .await
        .expect("Crear servidor");

    servidor.detener();
    servidor.servir().await.expect("servir termina sin error");
}

#[tokio::test]
async fn test_servidor_async_descarta_lineas_que_exceden_el_limite() {
    let direccion = iniciar_servidor().await;
    let cliente = TcpStream::connect(direccion)
        .await
        .expect("Conectar cliente");
    let (lectura, mut escritura) = cliente.into_split();
    let mut lector = BufReader::new(lectura);
    let mut solicitud_larga = vec![b'a'; MAX_BYTES_LINEA_SOLICITUD + 1];
    solicitud_larga.push(b'\n');

    escritura
        .write_all(&solicitud_larga)
        .await
        .expect("Enviar solicitud larga");
    assert!(matches!(
        leer_respuesta(&mut lector).await,
        RespuestaServidor::Error { .. }
    ));

    escritura
        .write_all(b"{\"tipo\":\"SugerirAsientos\",\"evento_id\":1,\"cantidad\":1}\n")
        .await
        .expect("Enviar solicitud válida");
    assert!(matches!(
        leer_respuesta(&mut lector).await,
        RespuestaServidor::AsientosSugeridos(_)
    ));
}
