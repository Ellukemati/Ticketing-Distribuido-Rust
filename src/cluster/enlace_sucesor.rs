//! Hilo que entrega al sucesor los mensajes del anillo en nombre del actor de control.

use crate::cluster::conexion_control::enviar_esperando_ack;
use crate::cluster::estado_cluster::EstadoCluster;
use crate::cluster::evento_control::EventoControl;
use crate::cluster::mensaje_control::MensajeControl;
use crate::cluster::nodo_par::NodoPar;
use crate::constantes::{TIMEOUT_CONEXION_CONTROL_MS, TIMEOUT_RESPUESTA_CONTROL_MS};
use std::io;
use std::sync::mpsc::{self, Receiver, Sender};
use std::thread;
use std::time::Duration;

/// Emisor de mensajes `Eleccion` y `Coordinador` hacia el siguiente nodo vivo del anillo.
///
/// Existe para que el actor nunca espere a la red: el actor deja el mensaje en un
/// canal y sigue atendiendo eventos. El enlace prueba los nodos en el orden de
/// [`EstadoCluster::orden_reintento`] y espera el `Ack` de cada envío antes de pasar al
/// siguiente mensaje, así los mensajes llegan al sucesor en el orden en que se enviaron.
pub struct EnlaceSucesor {
    destinos: Vec<NodoPar>,
    mensajes: Receiver<MensajeControl>,
    eventos: Sender<EventoControl>,
    timeout_conexion: Duration,
    timeout_respuesta: Duration,
}

impl EnlaceSucesor {
    /// Lanza el hilo del enlace y devuelve el canal por el que el actor le pasa mensajes.
    ///
    /// Cada nodo que no responde se informa con [`EventoControl::SucesorCaido`]. Si
    /// ningún otro nodo responde, el mensaje vuelve al propio actor como
    /// [`EventoControl::Mensaje`]: en un anillo de un solo nodo vivo, el sucesor es el
    /// propio nodo. El hilo termina cuando se descarta el emisor devuelto.
    pub fn iniciar(
        estado: &EstadoCluster,
        eventos: Sender<EventoControl>,
    ) -> Sender<MensajeControl> {
        let (emisor, mensajes) = mpsc::channel();
        let enlace = Self {
            destinos: estado.orden_reintento().into_iter().cloned().collect(),
            mensajes,
            eventos,
            timeout_conexion: Duration::from_millis(TIMEOUT_CONEXION_CONTROL_MS),
            timeout_respuesta: Duration::from_millis(TIMEOUT_RESPUESTA_CONTROL_MS),
        };
        thread::spawn(move || enlace.ejecutar());
        emisor
    }

    /// Entrega los mensajes de a uno hasta que el actor descarta el emisor.
    fn ejecutar(self) {
        while let Ok(mensaje) = self.mensajes.recv() {
            if !self.entregar(mensaje) {
                return;
            }
        }
    }

    /// Envía el mensaje al primer nodo vivo del anillo, o lo devuelve al actor.
    /// Devuelve `false` si el actor ya terminó.
    fn entregar(&self, mensaje: MensajeControl) -> bool {
        let linea = match mensaje.a_linea_ndjson() {
            Ok(linea) => linea,
            Err(error) => {
                eprintln!("[CONTROL] No se pudo serializar {mensaje:?}: {error}");
                return true;
            }
        };

        for destino in &self.destinos {
            match self.enviar_a(destino, &linea) {
                Ok(()) => return true,
                Err(error) => {
                    eprintln!(
                        "[CONTROL] El nodo #{} no recibió {mensaje:?}: {error}",
                        destino.id
                    );
                    let caido = EventoControl::SucesorCaido { id: destino.id };
                    if self.eventos.send(caido).is_err() {
                        return false;
                    }
                }
            }
        }

        self.eventos.send(EventoControl::Mensaje(mensaje)).is_ok()
    }

    /// Envía una línea al puerto de control del destino y espera su `Ack`.
    fn enviar_a(&self, destino: &NodoPar, linea: &str) -> io::Result<()> {
        enviar_esperando_ack(
            &destino.direccion_cluster(),
            linea,
            self.timeout_conexion,
            self.timeout_respuesta,
        )
    }
}
