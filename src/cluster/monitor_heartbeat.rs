//! Hilo que vigila al sucesor del anillo con heartbeats periódicos.

use crate::cluster::conexion_control::enviar_esperando_ack;
use crate::cluster::estado_cluster::EstadoCluster;
use crate::cluster::evento_control::EventoControl;
use crate::cluster::mensaje_control::MensajeControl;
use crate::cluster::nodo_par::NodoPar;
use crate::constantes::{
    INTERVALO_HEARTBEAT_MS, TIMEOUT_CONEXION_CONTROL_MS, TIMEOUT_HEARTBEAT_MS,
    TIMEOUT_RESPUESTA_CONTROL_MS,
};
use std::collections::BTreeSet;
use std::sync::mpsc::{self, Receiver, RecvTimeoutError, Sender};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

/// Detector de caídas del sucesor: le envía un `Heartbeat` cada `intervalo` y espera
/// su `Ack`.
///
/// Si pasa más de `timeout` desde el último `Ack`, informa al actor con
/// [`EventoControl::SucesorCaido`] y pasa a vigilar al siguiente nodo de
/// [`EstadoCluster::orden_reintento`]. El actor decide qué hacer: si el caído era el
/// líder lo olvida (`lider = None`) e inicia una elección nueva. Como cada nodo vigila
/// a su sucesor, la caída del líder la detecta su antecesor en el anillo y el resto de
/// los nodos se entera por el `Coordinador` de la elección que dispara.
///
/// Un heartbeat fallido no alcanza para declarar la caída: el `timeout` es varias
/// veces el `intervalo`, así una conexión lenta aislada no provoca una elección.
///
/// Los nodos declarados caídos se guardan en un conjunto. Cuando uno de ellos vuelve a
/// responder, el monitor lo vuelve a vigilar y avisa al actor con
/// [`EventoControl::SucesorRecuperado`], para que inicie una elección y un líder
/// desactualizado no quede atendiendo solo. Mientras haya caídos se prueban todos los
/// destinos, no solo hasta el vigilado: así la recuperación no depende de que el
/// índice del vigilado haya dado la vuelta a cero.
///
/// No modifica el estado del cluster: solo produce eventos hacia el actor.
pub struct MonitorHeartbeat {
    destinos: Vec<NodoPar>,
    eventos: Sender<EventoControl>,
    parada: Receiver<()>,
    vigilado: usize,
    /// Nodos a los que este monitor ya declaró caídos y todavía no vio responder.
    caidos: BTreeSet<u32>,
    ultimo_ack: Instant,
    intervalo: Duration,
    timeout: Duration,
    timeout_conexion: Duration,
    timeout_respuesta: Duration,
}

impl MonitorHeartbeat {
    /// Crea el monitor del nodo local a partir de la membresía del estado.
    ///
    /// Devuelve también el emisor de parada: el monitor termina cuando se envía `()`
    /// por él o cuando se descarta, así que quien lo lanza debe conservarlo mientras
    /// el monitor tenga que seguir vivo.
    pub fn nuevo(estado: &EstadoCluster, eventos: Sender<EventoControl>) -> (Self, Sender<()>) {
        let (emisor_parada, parada) = mpsc::channel();
        let monitor = Self {
            destinos: estado.orden_reintento().into_iter().cloned().collect(),
            eventos,
            parada,
            vigilado: 0,
            caidos: BTreeSet::new(),
            ultimo_ack: Instant::now(),
            intervalo: Duration::from_millis(INTERVALO_HEARTBEAT_MS),
            timeout: Duration::from_millis(TIMEOUT_HEARTBEAT_MS),
            timeout_conexion: Duration::from_millis(TIMEOUT_CONEXION_CONTROL_MS),
            timeout_respuesta: Duration::from_millis(TIMEOUT_RESPUESTA_CONTROL_MS),
        };
        (monitor, emisor_parada)
    }

    /// Cambia el período entre heartbeats y el tiempo sin `Ack` que declara la caída.
    pub fn con_tiempos(mut self, intervalo: Duration, timeout: Duration) -> Self {
        self.intervalo = intervalo;
        self.timeout = timeout;
        self
    }

    /// Lanza el monitor en un hilo propio.
    pub fn iniciar(self) -> JoinHandle<()> {
        thread::spawn(move || self.ejecutar())
    }

    /// Envía heartbeats hasta recibir la parada o hasta que el actor termine.
    ///
    /// El plazo del primer sucesor cuenta desde el arranque, así un nodo que todavía
    /// no levantó su puerto de control tiene `timeout` para hacerlo.
    pub fn ejecutar(mut self) {
        let linea = match MensajeControl::Heartbeat.a_linea_ndjson() {
            Ok(linea) => linea,
            Err(error) => {
                eprintln!("[HEARTBEAT] No se pudo serializar el heartbeat: {error}");
                return;
            }
        };
        let (timeout_conexion, timeout_respuesta) = (self.timeout_conexion, self.timeout_respuesta);
        let responde = |destino: &NodoPar| {
            enviar_esperando_ack(
                &destino.direccion_cluster(),
                &linea,
                timeout_conexion,
                timeout_respuesta,
            )
            .is_ok()
        };

        self.ultimo_ack = Instant::now();
        loop {
            match self.parada.recv_timeout(self.intervalo) {
                Err(RecvTimeoutError::Timeout) => {}
                Ok(()) | Err(RecvTimeoutError::Disconnected) => return,
            }
            if !self.latir(responde) {
                return;
            }
        }
    }

    /// Ejecuta un período: prueba destinos en orden, y si ninguno responde y venció el
    /// plazo, informa la caída del vigilado.
    ///
    /// Sin caídos pendientes se prueban los índices `0..=vigilado`, para preferir al
    /// sucesor más cercano. Con caídos se prueban todos, para detectar recuperaciones
    /// aunque el índice del vigilado haya vuelto a cero. `responde` envía el heartbeat
    /// a un nodo e indica si contestó `Ack`. Devuelve `false` si el actor ya terminó.
    fn latir(&mut self, mut responde: impl FnMut(&NodoPar) -> bool) -> bool {
        if self.destinos.is_empty() {
            return true;
        }

        let ultimo = if self.caidos.is_empty() {
            self.vigilado
        } else {
            self.destinos.len() - 1
        };

        for indice in 0..=ultimo {
            if !responde(&self.destinos[indice]) {
                continue;
            }

            let id = self.destinos[indice].id;
            self.vigilado = indice;
            self.ultimo_ack = Instant::now();
            if self.caidos.remove(&id) {
                eprintln!("[HEARTBEAT] El nodo #{id} volvió a responder");
                return self
                    .eventos
                    .send(EventoControl::SucesorRecuperado { id })
                    .is_ok();
            }
            return true;
        }

        let ahora = Instant::now();
        if ahora.saturating_duration_since(self.ultimo_ack) < self.timeout {
            return true;
        }

        let caido = self.destinos[self.vigilado].id;
        eprintln!(
            "[HEARTBEAT] El nodo #{caido} no respondió en {} ms: se lo considera caído",
            self.timeout.as_millis()
        );
        self.caidos.insert(caido);
        self.vigilado = (self.vigilado + 1) % self.destinos.len();
        self.ultimo_ack = ahora;
        self.eventos
            .send(EventoControl::MiembroCaidoHeartbeat { id: caido })
            .is_ok()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const TIMEOUT_PRUEBA: Duration = Duration::from_millis(50);

    fn monitor(ids: &[u32], propio: u32) -> (MonitorHeartbeat, Receiver<EventoControl>) {
        let pares: Vec<NodoPar> = ids
            .iter()
            .map(|&id| NodoPar::nuevo(id, "127.0.0.1", 8000, 7000))
            .collect();
        let estado = EstadoCluster::nuevo(propio, &pares).unwrap();
        let (emisor, eventos) = mpsc::channel();
        let (monitor, _parada) = MonitorHeartbeat::nuevo(&estado, emisor);
        (
            monitor.con_tiempos(Duration::from_millis(10), TIMEOUT_PRUEBA),
            eventos,
        )
    }

    fn vencer_plazo() {
        thread::sleep(TIMEOUT_PRUEBA + Duration::from_millis(10));
    }

    #[test]
    fn sucesor_que_responde_no_genera_eventos() {
        let (mut monitor, eventos) = monitor(&[1, 2, 3], 1);
        vencer_plazo();
        assert!(monitor.latir(|_| true));
        assert!(eventos.try_recv().is_err());
        assert_eq!(monitor.destinos[monitor.vigilado].id, 2);
    }

    #[test]
    fn un_heartbeat_perdido_antes_del_plazo_no_es_una_caida() {
        let (mut monitor, eventos) = monitor(&[1, 2, 3], 1);
        assert!(monitor.latir(|_| false));
        assert!(eventos.try_recv().is_err());
        assert_eq!(monitor.destinos[monitor.vigilado].id, 2);
    }

    #[test]
    fn plazo_vencido_informa_la_caida_y_vigila_al_siguiente() {
        let (mut monitor, eventos) = monitor(&[1, 2, 3], 1);
        vencer_plazo();
        assert!(monitor.latir(|_| false));
        assert_eq!(
            eventos.try_recv().unwrap(),
            EventoControl::MiembroCaidoHeartbeat { id: 2 }
        );
        assert_eq!(monitor.destinos[monitor.vigilado].id, 3);
        assert!(monitor.caidos.contains(&2));

        assert!(monitor.latir(|_| false), "el siguiente tiene plazo propio");
        assert!(eventos.try_recv().is_err());
    }

    #[test]
    fn sucesor_que_vuelve_avisa_con_sucesor_recuperado() {
        let (mut monitor, eventos) = monitor(&[1, 2, 3], 1);
        vencer_plazo();
        monitor.latir(|_| false);
        assert_eq!(
            eventos.try_recv().unwrap(),
            EventoControl::MiembroCaidoHeartbeat { id: 2 }
        );

        let mut probados = Vec::new();
        assert!(monitor.latir(|destino| {
            probados.push(destino.id);
            destino.id == 2
        }));
        assert_eq!(probados, vec![2], "con caídos se prueba desde el primero");
        assert_eq!(monitor.destinos[monitor.vigilado].id, 2);
        assert!(!monitor.caidos.contains(&2));
        assert_eq!(
            eventos.try_recv().unwrap(),
            EventoControl::SucesorRecuperado { id: 2 }
        );
    }

    #[test]
    fn recuperacion_se_detecta_aunque_el_vigilado_haya_vuelto_a_cero() {
        let (mut monitor, eventos) = monitor(&[1, 2, 3], 1);
        vencer_plazo();
        assert!(monitor.latir(|_| false));
        assert_eq!(eventos.try_recv().unwrap().id_caido(), Some(2));
        vencer_plazo();
        assert!(monitor.latir(|_| false));
        assert_eq!(eventos.try_recv().unwrap().id_caido(), Some(3));
        assert_eq!(monitor.vigilado, 0);
        assert_eq!(monitor.caidos, BTreeSet::from([2, 3]));

        assert!(monitor.latir(|destino| destino.id == 3));
        assert_eq!(
            eventos.try_recv().unwrap(),
            EventoControl::SucesorRecuperado { id: 3 }
        );
        assert_eq!(monitor.destinos[monitor.vigilado].id, 3);
        assert_eq!(monitor.caidos, BTreeSet::from([2]));
    }

    #[test]
    fn nodo_unico_no_vigila_a_nadie() {
        let (mut monitor, eventos) = monitor(&[4], 4);
        vencer_plazo();
        assert!(monitor.latir(|_| panic!("no hay a quién enviar")));
        assert!(eventos.try_recv().is_err());
    }

    #[test]
    fn actor_terminado_detiene_el_monitor() {
        let (mut monitor, eventos) = monitor(&[1, 2], 1);
        drop(eventos);
        vencer_plazo();
        assert!(!monitor.latir(|_| false));
    }

    #[test]
    fn la_parada_termina_el_hilo() {
        let pares = [NodoPar::nuevo(1, "127.0.0.1", 8000, 7000)];
        let estado = EstadoCluster::nuevo(1, &pares).unwrap();
        let (emisor, _eventos) = mpsc::channel();
        let (monitor, parada) = MonitorHeartbeat::nuevo(&estado, emisor);
        let hilo = monitor
            .con_tiempos(Duration::from_millis(10), TIMEOUT_PRUEBA)
            .iniciar();
        parada.send(()).unwrap();
        hilo.join().unwrap();
    }

    impl EventoControl {
        fn id_caido(&self) -> Option<u32> {
            match self {
                EventoControl::SucesorCaido { id }
                | EventoControl::MiembroCaidoHeartbeat { id } => Some(*id),
                _ => None,
            }
        }
    }
}
