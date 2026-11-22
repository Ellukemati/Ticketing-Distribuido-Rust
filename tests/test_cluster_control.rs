//! Pruebas del plano de control por TCP: elección Chang-Roberts y reenvío de operaciones.

use std::io::{self, BufRead, BufReader, Write};
use std::net::{Shutdown, TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::Sender;
use std::sync::{Arc, RwLock};
use std::thread;
use std::time::{Duration, Instant};
use tp_besteffort::cluster::{
    EstadoCluster, EventoControl, MensajeControl, MonitorHeartbeat, NodoControl, NodoPar,
    RespuestaControl, ServidorControl,
};
use tp_besteffort::concurrencia::MotorMutex;
use tp_besteffort::dominio::{Evento, MotorReserva};
use tp_besteffort::protocolo::{RespuestaServidor, SolicitudCliente, SugerirRequestJson};
use tp_besteffort::red::SesionCliente;

const ESPERA_MAXIMA: Duration = Duration::from_secs(10);

fn puerto_libre() -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").expect("Reservar puerto");
    listener.local_addr().expect("Dirección local").port()
}

fn membresia(ids: &[u32]) -> Vec<NodoPar> {
    ids.iter()
        .map(|&id| NodoPar::nuevo(id, "127.0.0.1", puerto_libre(), puerto_libre()))
        .collect()
}

fn sesion() -> Arc<SesionCliente> {
    let evento = Evento::nuevo(1, "Prueba", 2, 5).expect("Crear evento");
    let motor: Arc<dyn MotorReserva> = Arc::new(MotorMutex::nuevo(vec![evento]));
    Arc::new(SesionCliente::nuevo(motor))
}

/// Levanta el servidor de control y el actor del nodo `id`.
fn levantar_nodo(
    id: u32,
    pares: &[NodoPar],
) -> (Sender<EventoControl>, Arc<RwLock<EstadoCluster>>) {
    let estado = EstadoCluster::nuevo(id, pares).expect("Crear estado");
    let direccion = estado.miembros[&id].direccion_cluster();
    let (nodo, eventos) = NodoControl::sobre_tcp(estado);
    let publicado = nodo.estado_publicado();

    let servidor = ServidorControl::nuevo(direccion, eventos.clone(), publicado.clone(), sesion())
        .expect("Abrir puerto de control");
    thread::spawn(move || servidor.servir());
    nodo.iniciar();
    (eventos, publicado)
}

fn esperar_lider(estados: &[Arc<RwLock<EstadoCluster>>], lider: u32) {
    let inicio = Instant::now();
    while inicio.elapsed() < ESPERA_MAXIMA {
        let listos = estados.iter().all(|estado| {
            let estado = estado.read().expect("Leer estado");
            estado.lider == Some(lider) && estado.es_lider() == (estado.id_propio == lider)
        });
        if listos {
            return;
        }
        thread::sleep(Duration::from_millis(20));
    }
    panic!("Los nodos no eligieron al líder #{lider} a tiempo");
}

fn pedir(direccion: &str, mensaje: &MensajeControl) -> RespuestaControl {
    let mut conexion = TcpStream::connect(direccion).expect("Conectar al puerto de control");
    conexion
        .write_all(mensaje.a_linea_ndjson().expect("Serializar").as_bytes())
        .expect("Enviar");
    let mut linea = String::new();
    BufReader::new(conexion)
        .read_line(&mut linea)
        .expect("Leer respuesta");
    RespuestaControl::desde_linea_ndjson(&linea).expect("Respuesta válida")
}

#[test]
fn test_tres_nodos_eligen_al_mayor_y_solo_el_lider_resuelve_operaciones() {
    let pares = membresia(&[1, 2, 3]);
    let nodos: Vec<_> = [1, 2, 3]
        .iter()
        .map(|&id| levantar_nodo(id, &pares))
        .collect();
    let estados: Vec<_> = nodos.iter().map(|(_, estado)| Arc::clone(estado)).collect();
    esperar_lider(&estados, 3);

    let operacion = MensajeControl::Operacion(SolicitudCliente::SugerirAsientos(
        SugerirRequestJson::nuevo(1, 2),
    ));
    assert_eq!(
        pedir(&pares[0].direccion_cluster(), &operacion),
        RespuestaControl::NoSoyLider { lider_id: Some(3) }
    );
    match pedir(&pares[2].direccion_cluster(), &operacion) {
        RespuestaControl::Resultado(RespuestaServidor::AsientosSugeridos(respuesta)) => {
            assert_eq!(respuesta.asientos_sugeridos.len(), 2);
        }
        otra => panic!("Se esperaba una sugerencia y llegó {otra:?}"),
    }
    assert_eq!(
        pedir(&pares[1].direccion_cluster(), &MensajeControl::Heartbeat),
        RespuestaControl::Ack
    );

    for (eventos, _) in nodos {
        let _ = eventos.send(EventoControl::Detener);
    }
}

#[test]
fn test_nodo_caido_se_saltea_y_gana_el_mayor_vivo() {
    let pares = membresia(&[1, 2, 3]);
    let nodos: Vec<_> = [1, 2].iter().map(|&id| levantar_nodo(id, &pares)).collect();
    let estados: Vec<_> = nodos.iter().map(|(_, estado)| Arc::clone(estado)).collect();
    esperar_lider(&estados, 2);

    for (eventos, _) in nodos {
        let _ = eventos.send(EventoControl::Detener);
    }
}

/// Reenvía las conexiones de `escucha` hacia `destino` mientras `activo` sea `true`.
/// Al apagarlo se cierra el listener: el nodo de atrás queda inalcanzable.
fn proxy(escucha: &str, destino: String) -> Arc<AtomicBool> {
    let listener = TcpListener::bind(escucha).expect("Abrir proxy");
    listener.set_nonblocking(true).expect("Proxy no bloqueante");
    let activo = Arc::new(AtomicBool::new(true));
    let bandera = Arc::clone(&activo);
    thread::spawn(move || {
        while bandera.load(Ordering::SeqCst) {
            match listener.accept() {
                Ok((entrante, _)) => {
                    let destino = destino.clone();
                    thread::spawn(move || {
                        let _ = entrante.set_nonblocking(false);
                        let Ok(saliente) = TcpStream::connect(destino) else {
                            return;
                        };
                        let (mut ida_lector, mut ida_escritor) =
                            (entrante.try_clone().unwrap(), saliente.try_clone().unwrap());
                        thread::spawn(move || {
                            let _ = io::copy(&mut ida_lector, &mut ida_escritor);
                            let _ = ida_escritor.shutdown(Shutdown::Write);
                        });
                        let (mut vuelta_lector, mut vuelta_escritor) = (saliente, entrante);
                        let _ = io::copy(&mut vuelta_lector, &mut vuelta_escritor);
                        let _ = vuelta_escritor.shutdown(Shutdown::Write);
                    });
                }
                Err(_) => thread::sleep(Duration::from_millis(5)),
            }
        }
    });
    activo
}

#[test]
fn test_caida_del_lider_detectada_por_heartbeat_elige_uno_nuevo() {
    let pares = membresia(&[11, 12, 13]);
    let mut nodos = Vec::new();
    let mut paradas = Vec::new();
    let mut proxy_lider = None;

    for &id in &[11, 12, 13] {
        let mut miembros = pares.clone();
        if id == 13 {
            let interno = NodoPar::nuevo(13, "127.0.0.1", puerto_libre(), puerto_libre());
            proxy_lider = Some(proxy(
                &pares[2].direccion_cluster(),
                interno.direccion_cluster(),
            ));
            miembros[2] = interno;
        }
        let (eventos, estado) = levantar_nodo(id, &miembros);
        let estado_inicial = EstadoCluster::nuevo(id, &pares).expect("Crear estado");
        let (monitor, parada) = MonitorHeartbeat::nuevo(&estado_inicial, eventos.clone());
        monitor
            .con_tiempos(Duration::from_millis(50), Duration::from_millis(300))
            .iniciar();
        paradas.push(parada);
        nodos.push((eventos, estado));
    }
    let estados: Vec<_> = nodos.iter().map(|(_, estado)| Arc::clone(estado)).collect();
    esperar_lider(&estados, 13);

    let _ = nodos[2].0.send(EventoControl::Detener);
    drop(paradas.pop());
    proxy_lider
        .expect("Proxy del líder")
        .store(false, Ordering::SeqCst);

    esperar_lider(&estados[..2], 12);
    for (eventos, _) in nodos {
        let _ = eventos.send(EventoControl::Detener);
    }
}

#[test]
fn test_nodo_unico_se_elige_a_si_mismo() {
    let pares = membresia(&[7]);
    let (eventos, estado) = levantar_nodo(7, &pares);
    esperar_lider(&[estado], 7);
    let _ = eventos.send(EventoControl::Detener);
}
