//! Pruebas de integración del puerto de clientes que sigue al rol del nodo.

use std::io::{BufRead, BufReader, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::Arc;
use std::time::Duration;
use tp_besteffort::cluster::RolNodo;
use tp_besteffort::dominio::MotorReservaMock;
use tp_besteffort::protocolo::RespuestaServidor;
use tp_besteffort::red::{PuertoClientes, SesionCliente};

const SUGERENCIA: &[u8] = b"{\"tipo\":\"SugerirAsientos\",\"evento_id\":1,\"cantidad\":1}\n";

fn crear_puerto(direccion: &str) -> PuertoClientes {
    let motor = Arc::new(MotorReservaMock::nuevo());
    PuertoClientes::nuevo(direccion, 2, Arc::new(SesionCliente::nuevo(motor)))
}

fn direccion_libre() -> SocketAddr {
    TcpListener::bind("127.0.0.1:0")
        .and_then(|listener| listener.local_addr())
        .expect("Reservar un puerto libre")
}

fn conectar(direccion: SocketAddr) -> std::io::Result<TcpStream> {
    let conexion = TcpStream::connect_timeout(&direccion, Duration::from_secs(1))?;
    conexion.set_read_timeout(Some(Duration::from_secs(2)))?;
    Ok(conexion)
}

fn sugerir(conexion: &mut TcpStream) -> RespuestaServidor {
    conexion.write_all(SUGERENCIA).expect("Enviar sugerencia");
    let mut linea = String::new();
    BufReader::new(conexion.try_clone().expect("Clonar conexión"))
        .read_line(&mut linea)
        .expect("Leer respuesta");
    serde_json::from_str(&linea).expect("Deserializar respuesta")
}

#[test]
fn test_seguidor_atiende_clientes_y_lider_no() {
    let direccion = direccion_libre();
    let mut puerto = crear_puerto(&direccion.to_string());
    assert!(!puerto.esta_abierto());

    puerto
        .aplicar_rol(RolNodo::Seguidor)
        .expect("Abrir como seguidor");
    assert!(puerto.esta_abierto());
    let mut cliente = conectar(direccion).expect("Conectar al seguidor");
    assert!(matches!(
        sugerir(&mut cliente),
        RespuestaServidor::AsientosSugeridos(_)
    ));

    puerto
        .aplicar_rol(RolNodo::Lider)
        .expect("Cerrar como líder");
    assert!(!puerto.esta_abierto());
    assert!(conectar(direccion).is_err(), "el líder no acepta clientes");
    assert!(
        matches!(
            sugerir(&mut cliente),
            RespuestaServidor::AsientosSugeridos(_)
        ),
        "la conexión abierta antes del cambio de rol se sigue atendiendo"
    );
}

#[test]
fn test_puerto_se_reabre_en_la_misma_direccion() {
    let direccion = direccion_libre();
    let mut puerto = crear_puerto(&direccion.to_string());

    for _ in 0..3 {
        puerto.aplicar_rol(RolNodo::Seguidor).expect("Abrir");
        let mut cliente = conectar(direccion).expect("Conectar");
        assert!(matches!(
            sugerir(&mut cliente),
            RespuestaServidor::AsientosSugeridos(_)
        ));
        puerto.aplicar_rol(RolNodo::Lider).expect("Cerrar");
    }
}

#[test]
fn test_abrir_y_cerrar_son_idempotentes() {
    let mut puerto = crear_puerto("127.0.0.1:0");
    let primera = puerto.abrir().expect("Abrir");
    let segunda = puerto.abrir().expect("Abrir de nuevo");
    assert_eq!(primera, segunda, "no se asocia un segundo listener");

    puerto.cerrar().expect("Cerrar");
    puerto.cerrar().expect("Cerrar de nuevo");
    assert!(!puerto.esta_abierto());
}
