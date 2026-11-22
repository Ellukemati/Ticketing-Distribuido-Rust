//! RPC de un seguidor hacia el líder para las operaciones de los clientes.

use crate::cluster::conexion_control::{conectar, leer_linea};
use crate::cluster::estado_cluster::EstadoCluster;
use crate::cluster::evento_control::EventoControl;
use crate::cluster::fallo_reenvio::FalloReenvio;
use crate::cluster::mensaje_control::MensajeControl;
use crate::cluster::nodo_par::NodoPar;
use crate::cluster::respuesta_control::RespuestaControl;
use crate::constantes::{
    INTERVALO_CONSULTA_LIDER_MS, MAX_INTENTOS_REENVIO_LIDER, TIMEOUT_CONEXION_CONTROL_MS,
    TIMEOUT_ESPERA_LIDER_MS, TIMEOUT_RESPUESTA_OPERACION_MS,
};
use crate::protocolo::{RespuestaServidor, SolicitudCliente};
use std::io::{self, BufReader, Write};
use std::net::TcpStream;
use std::sync::mpsc::Sender;
use std::sync::{Arc, PoisonError, RwLock};
use std::thread;
use std::time::{Duration, Instant};

/// Reenvía al líder las operaciones que un seguidor recibe de sus clientes.
///
/// Cada operación usa una conexión propia al puerto de control del líder, así varias
/// sesiones reenvían en paralelo sin compartir sockets ni locks: una compra que espera
/// un cobro largo no frena a las demás. El líder se lee de la copia que publica
/// [`crate::cluster::NodoControl`]; el lock de lectura se suelta antes de conectar.
///
/// # Reintentos
///
/// - `NoSoyLider { lider_id: Some(id) }`: la copia local estaba atrasada; se reintenta
///   en el acto contra el líder indicado.
/// - `NoSoyLider { lider_id: None }`: el destino está en plena elección; se espera a que
///   la copia local anuncie otro líder.
/// - El destino no acepta la conexión: se avisa al actor con
///   [`EventoControl::LiderInalcanzable`] (que dispara una elección) y se espera al
///   líder nuevo.
/// - La operación se envió y no llegó respuesta: **no** se reintenta, porque el líder
///   pudo haberla ejecutado y ni una compra ni una validación de ingreso son
///   idempotentes. Se responde un error que lo aclara.
///
/// La espera de un líder está acotada por un plazo total y los destinos probados por
/// [`MAX_INTENTOS_REENVIO_LIDER`]; al agotarse cualquiera se responde error al cliente.
pub struct ClienteLider {
    estado: Arc<RwLock<EstadoCluster>>,
    eventos: Sender<EventoControl>,
    timeout_conexion: Duration,
    timeout_respuesta: Duration,
    espera_lider: Duration,
    intervalo_consulta: Duration,
    max_intentos: usize,
}

impl ClienteLider {
    /// Crea el cliente a partir de la copia publicada del estado y del canal de eventos
    /// del actor de control.
    pub fn nuevo(estado: Arc<RwLock<EstadoCluster>>, eventos: Sender<EventoControl>) -> Self {
        Self {
            estado,
            eventos,
            timeout_conexion: Duration::from_millis(TIMEOUT_CONEXION_CONTROL_MS),
            timeout_respuesta: Duration::from_millis(TIMEOUT_RESPUESTA_OPERACION_MS),
            espera_lider: Duration::from_millis(TIMEOUT_ESPERA_LIDER_MS),
            intervalo_consulta: Duration::from_millis(INTERVALO_CONSULTA_LIDER_MS),
            max_intentos: MAX_INTENTOS_REENVIO_LIDER,
        }
    }

    /// Cambia el plazo total para conocer un líder y el tiempo máximo de espera de la
    /// respuesta a una operación.
    pub fn con_tiempos(mut self, espera_lider: Duration, timeout_respuesta: Duration) -> Self {
        self.espera_lider = espera_lider;
        self.timeout_respuesta = timeout_respuesta;
        self
    }

    /// Ejecuta la solicitud en el líder y devuelve su respuesta, o un error si no se
    /// pudo obtener un resultado.
    pub fn reenviar(&self, solicitud: SolicitudCliente) -> RespuestaServidor {
        let linea = match MensajeControl::Operacion(solicitud).a_linea_ndjson() {
            Ok(linea) => linea,
            Err(error) => {
                return RespuestaServidor::error(format!(
                    "No se pudo serializar la operación: {error}"
                ))
            }
        };

        let limite = Instant::now() + self.espera_lider;
        let mut descartado = None;
        let mut pista = None;

        for _ in 0..self.max_intentos {
            let siguiente = match pista.take() {
                Some(id) => self.miembro(id),
                None => self.esperar_lider(descartado, limite),
            };
            let Some((ronda, destino)) = siguiente else {
                return RespuestaServidor::error(
                    "No hay un líder disponible en el cluster; reintente en unos segundos",
                );
            };

            match self.enviar(&destino, &linea) {
                Ok(RespuestaControl::Resultado(respuesta)) => return respuesta,
                Ok(RespuestaControl::NoSoyLider { lider_id }) => {
                    pista = lider_id.filter(|&id| id != destino.id);
                    descartado = Some((ronda, destino.id));
                }
                Ok(RespuestaControl::Ack) => {
                    return RespuestaServidor::error(format!(
                        "El nodo #{} respondió Ack a una operación",
                        destino.id
                    ));
                }
                Err(FalloReenvio::SinConexion(error)) => {
                    eprintln!(
                        "[CONTROL] No se pudo conectar con el líder #{}: {error}",
                        destino.id
                    );
                    self.avisar_caida(destino.id);
                    descartado = Some((ronda, destino.id));
                }
                Err(FalloReenvio::SinRespuesta(error)) => {
                    return RespuestaServidor::error(format!(
                        "No se recibió la respuesta del líder #{}; la operación pudo haberse \
                         ejecutado: {error}",
                        destino.id
                    ));
                }
            }
        }

        RespuestaServidor::error(format!(
            "No se pudo llegar al líder del cluster tras {} intentos",
            self.max_intentos
        ))
    }

    /// Devuelve la ronda publicada y el miembro con el identificador indicado.
    fn miembro(&self, id: u32) -> Option<(u64, NodoPar)> {
        let copia = self.estado.read().unwrap_or_else(PoisonError::into_inner);
        copia
            .miembros
            .get(&id)
            .map(|nodo| (copia.ronda, nodo.clone()))
    }

    /// Espera hasta `limite` a que la copia publicada tenga un líder aceptable.
    ///
    /// `descartado` es la ronda y el id de un destino que ya falló: ese mismo id se
    /// vuelve a aceptar solo si lo confirma una ronda más nueva.
    fn esperar_lider(
        &self,
        descartado: Option<(u64, u32)>,
        limite: Instant,
    ) -> Option<(u64, NodoPar)> {
        loop {
            if let Some(lider) = self.lider_publicado(descartado) {
                return Some(lider);
            }
            let restante = limite.saturating_duration_since(Instant::now());
            if restante.is_zero() {
                return None;
            }
            thread::sleep(self.intervalo_consulta.min(restante));
        }
    }

    /// Lee el líder de la copia publicada, salvo que sea el destino descartado.
    fn lider_publicado(&self, descartado: Option<(u64, u32)>) -> Option<(u64, NodoPar)> {
        let copia = self.estado.read().unwrap_or_else(PoisonError::into_inner);
        let id = copia.lider?;
        if descartado.is_some_and(|(ronda, fallido)| fallido == id && copia.ronda <= ronda) {
            return None;
        }
        copia
            .miembros
            .get(&id)
            .map(|nodo| (copia.ronda, nodo.clone()))
    }

    /// Avisa al actor que el líder no acepta conexiones, si la copia todavía lo tiene
    /// como líder (si no, ya se lo reemplazó y no hace falta otra elección).
    fn avisar_caida(&self, id: u32) {
        let sigue_siendo_lider = self
            .estado
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .lider
            == Some(id);
        if sigue_siendo_lider {
            let _ = self.eventos.send(EventoControl::LiderInalcanzable);
        }
    }

    /// Envía la operación al puerto de control del destino y lee su respuesta.
    fn enviar(&self, destino: &NodoPar, linea: &str) -> Result<RespuestaControl, FalloReenvio> {
        let conexion = conectar(&destino.direccion_cluster(), self.timeout_conexion)
            .map_err(FalloReenvio::SinConexion)?;
        self.intercambiar(conexion, linea)
            .map_err(FalloReenvio::SinRespuesta)
    }

    /// Escribe la línea en una conexión ya abierta y espera una única respuesta.
    fn intercambiar(&self, mut conexion: TcpStream, linea: &str) -> io::Result<RespuestaControl> {
        conexion.set_read_timeout(Some(self.timeout_respuesta))?;
        conexion.set_write_timeout(Some(self.timeout_respuesta))?;
        conexion.write_all(linea.as_bytes())?;
        conexion.flush()?;

        let respuesta = leer_linea(&mut BufReader::new(&conexion))?.ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "el líder cerró la conexión sin responder",
            )
        })?;
        RespuestaControl::desde_linea_ndjson(&respuesta)
            .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocolo::{SugerirRequestJson, SugerirResponseJson};
    use std::net::TcpListener;
    use std::sync::mpsc::{self, Receiver};
    use std::thread::JoinHandle;

    /// Identificador del nodo local en las pruebas: nunca es el destino de un reenvío.
    const ID_LOCAL: u32 = 9;

    fn solicitud() -> SolicitudCliente {
        SolicitudCliente::SugerirAsientos(SugerirRequestJson::nuevo(1, 2))
    }

    fn resultado() -> RespuestaServidor {
        RespuestaServidor::AsientosSugeridos(SugerirResponseJson::nuevo(1, vec![4, 5]))
    }

    /// Nodo de control falso: atiende una conexión por respuesta, en orden. `None`
    /// cierra la conexión sin responder. Devuelve el puerto y el hilo, que al terminar
    /// entrega las líneas recibidas.
    fn nodo_falso(respuestas: Vec<Option<RespuestaControl>>) -> (u16, JoinHandle<Vec<String>>) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let puerto = listener.local_addr().unwrap().port();
        let hilo = thread::spawn(move || {
            let mut recibidas = Vec::new();
            for respuesta in respuestas {
                let (mut conexion, _) = listener.accept().unwrap();
                let linea = leer_linea(&mut BufReader::new(&conexion)).unwrap();
                recibidas.push(linea.unwrap_or_default());
                if let Some(respuesta) = respuesta {
                    let linea = respuesta.a_linea_ndjson().unwrap();
                    conexion.write_all(linea.as_bytes()).unwrap();
                }
            }
            recibidas
        });
        (puerto, hilo)
    }

    /// Puerto en el que nadie escucha: simula un líder caído.
    fn puerto_cerrado() -> u16 {
        TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port()
    }

    /// Copia publicada con los miembros `(id, puerto de control)` más el nodo local y,
    /// si se indica, el líder anunciado en una ronda.
    fn estado(miembros: &[(u32, u16)], lider: Option<(u64, u32)>) -> Arc<RwLock<EstadoCluster>> {
        let mut pares: Vec<NodoPar> = miembros
            .iter()
            .map(|&(id, puerto)| NodoPar::nuevo(id, "127.0.0.1", 0, puerto))
            .collect();
        pares.push(NodoPar::nuevo(ID_LOCAL, "127.0.0.1", 0, 0));
        let mut estado = EstadoCluster::nuevo(ID_LOCAL, &pares).unwrap();
        if let Some((ronda, id)) = lider {
            assert!(estado.aplicar_coordinador(ronda, id));
        }
        Arc::new(RwLock::new(estado))
    }

    fn cliente(estado: &Arc<RwLock<EstadoCluster>>) -> (ClienteLider, Receiver<EventoControl>) {
        let (emisor, eventos) = mpsc::channel();
        let cliente = ClienteLider::nuevo(Arc::clone(estado), emisor)
            .con_tiempos(Duration::from_secs(2), Duration::from_secs(2));
        (cliente, eventos)
    }

    /// Anuncia un líder nuevo en la copia, como lo haría el actor tras una elección.
    fn anunciar_lider(estado: &RwLock<EstadoCluster>, ronda: u64, lider: u32) {
        assert!(estado.write().unwrap().aplicar_coordinador(ronda, lider));
    }

    #[test]
    fn devuelve_el_resultado_del_lider() {
        let (puerto, nodo) = nodo_falso(vec![Some(RespuestaControl::Resultado(resultado()))]);
        let estado = estado(&[(1, puerto)], Some((1, 1)));
        let (cliente, eventos) = cliente(&estado);

        assert_eq!(cliente.reenviar(solicitud()), resultado());

        let recibidas = nodo.join().unwrap();
        assert_eq!(
            MensajeControl::desde_linea_ndjson(&recibidas[0]).unwrap(),
            MensajeControl::Operacion(solicitud())
        );
        assert!(eventos.try_recv().is_err());
    }

    #[test]
    fn no_soy_lider_con_pista_reintenta_contra_el_indicado() {
        let (puerto_viejo, viejo) = nodo_falso(vec![Some(RespuestaControl::NoSoyLider {
            lider_id: Some(2),
        })]);
        let (puerto_nuevo, nuevo) =
            nodo_falso(vec![Some(RespuestaControl::Resultado(resultado()))]);
        let estado = estado(&[(1, puerto_viejo), (2, puerto_nuevo)], Some((1, 1)));
        let (cliente, eventos) = cliente(&estado);

        assert_eq!(cliente.reenviar(solicitud()), resultado());
        assert_eq!(viejo.join().unwrap().len(), 1);
        assert_eq!(nuevo.join().unwrap().len(), 1);
        assert!(eventos.try_recv().is_err(), "no hace falta una elección");
    }

    #[test]
    fn no_soy_lider_sin_pista_espera_al_proximo_lider() {
        let (puerto_1, nodo_1) =
            nodo_falso(vec![Some(RespuestaControl::NoSoyLider { lider_id: None })]);
        let (puerto_2, nodo_2) = nodo_falso(vec![Some(RespuestaControl::Resultado(resultado()))]);
        let estado = estado(&[(1, puerto_1), (2, puerto_2)], Some((1, 1)));
        let (cliente, _eventos) = cliente(&estado);

        let copia = Arc::clone(&estado);
        let eleccion = thread::spawn(move || {
            thread::sleep(Duration::from_millis(200));
            anunciar_lider(&copia, 2, 2);
        });

        assert_eq!(cliente.reenviar(solicitud()), resultado());
        eleccion.join().unwrap();
        assert_eq!(nodo_1.join().unwrap().len(), 1);
        assert_eq!(nodo_2.join().unwrap().len(), 1);
    }

    #[test]
    fn lider_caido_dispara_eleccion_y_reintenta_con_el_nuevo() {
        let (puerto_2, nodo_2) = nodo_falso(vec![Some(RespuestaControl::Resultado(resultado()))]);
        let estado = estado(&[(1, puerto_cerrado()), (2, puerto_2)], Some((1, 1)));
        let (cliente, eventos) = cliente(&estado);

        let copia = Arc::clone(&estado);
        let actor = thread::spawn(move || {
            let evento = eventos.recv().unwrap();
            anunciar_lider(&copia, 2, 2);
            evento
        });

        assert_eq!(cliente.reenviar(solicitud()), resultado());
        assert_eq!(actor.join().unwrap(), EventoControl::LiderInalcanzable);
        assert_eq!(nodo_2.join().unwrap().len(), 1);
    }

    #[test]
    fn el_mismo_lider_reelegido_en_una_ronda_nueva_se_vuelve_a_aceptar() {
        let (puerto, nodo) = nodo_falso(vec![Some(RespuestaControl::Resultado(resultado()))]);
        let estado = estado(&[(1, puerto)], Some((1, 1)));
        let (cliente, _eventos) = cliente(&estado);

        assert!(cliente.lider_publicado(Some((1, 1))).is_none());
        anunciar_lider(&estado, 2, 1);
        assert_eq!(cliente.lider_publicado(Some((1, 1))).unwrap().1.id, 1);

        assert_eq!(cliente.reenviar(solicitud()), resultado());
        nodo.join().unwrap();
    }

    #[test]
    fn sin_respuesta_no_reintenta_ni_dispara_eleccion() {
        let (puerto, nodo) = nodo_falso(vec![None]);
        let estado = estado(&[(1, puerto)], Some((1, 1)));
        let (cliente, eventos) = cliente(&estado);

        let respuesta = cliente.reenviar(solicitud());
        assert!(
            matches!(&respuesta, RespuestaServidor::Error { mensaje } if mensaje.contains("pudo haberse")),
            "{respuesta:?}"
        );
        assert_eq!(nodo.join().unwrap().len(), 1);
        assert!(eventos.try_recv().is_err());
    }

    #[test]
    fn sin_lider_conocido_responde_error_al_vencer_el_plazo() {
        let estado = estado(&[(1, puerto_cerrado())], None);
        let (emisor, _eventos) = mpsc::channel();
        let cliente = ClienteLider::nuevo(estado, emisor)
            .con_tiempos(Duration::from_millis(150), Duration::from_secs(1));

        let inicio = Instant::now();
        let respuesta = cliente.reenviar(solicitud());
        assert!(inicio.elapsed() >= Duration::from_millis(150));
        assert!(matches!(respuesta, RespuestaServidor::Error { .. }));
    }

    #[test]
    fn pistas_que_rebotan_agotan_los_intentos() {
        let rebotes = |destino| {
            vec![
                Some(RespuestaControl::NoSoyLider {
                    lider_id: Some(destino)
                });
                2
            ]
        };
        let (puerto_1, nodo_1) = nodo_falso(rebotes(2));
        let (puerto_2, nodo_2) = nodo_falso(rebotes(1));
        let estado = estado(&[(1, puerto_1), (2, puerto_2)], Some((1, 1)));
        let (cliente, _eventos) = cliente(&estado);

        let respuesta = cliente.reenviar(solicitud());
        assert!(matches!(respuesta, RespuestaServidor::Error { .. }));
        let intentos = nodo_1.join().unwrap().len() + nodo_2.join().unwrap().len();
        assert_eq!(intentos, MAX_INTENTOS_REENVIO_LIDER);
    }
}
