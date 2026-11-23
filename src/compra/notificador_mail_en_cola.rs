//! Notificador que deja los mails en una cola acotada y los envía desde hilos propios.

use crate::compra::configuracion_cola_mail::ConfiguracionColaMail;
use crate::compra::notificador_mail::NotificadorMail;
use crate::compra::registro_mails_fallidos::RegistroMailsFallidos;
use crate::compra::resultado_notificacion::ResultadoNotificacion;
use crate::protocolo::solicitud_mail_json::SolicitudMailJson;
use std::sync::mpsc::{sync_channel, Receiver, SyncSender, TrySendError};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};

/// Saca el envío del mail del camino de la compra.
///
/// [`notificar`](NotificadorMail::notificar) solo deja el mail en una cola y vuelve: nunca
/// espera al servicio de mail, así que un mail lento o caído no ocupa a los workers que
/// atienden a los clientes. Unos hilos propios sacan los mails de la cola y los envían con
/// un [`NotificadorMail`] interno (por ejemplo, `NotificadorMailTcp`), reintentando cuando
/// falla, con una espera que se duplica en cada reintento.
///
/// La cola es acotada: con la cola llena el mail nuevo se descarta, `notificar` devuelve
/// [`ResultadoNotificacion::Fallido`] y el mail queda en el registro de no entregados. Lo
/// mismo pasa con un mail que agota sus intentos. La entrega es "al menos una vez": si el
/// servicio despachó un mail pero la respuesta se perdió, el reintento lo duplica.
///
/// # Sincronización
///
/// - El `Receiver` lo comparten los hilos con un `Mutex`. Ese lock se toma solo para
///   esperar el próximo mail y se suelta **antes** de enviarlo, así un envío lento no
///   frena a los otros hilos.
/// - Una marca de cierre (otro `Mutex`) le avisa a los hilos que no deben seguir esperando
///   entre reintentos.
/// - El registro de fallidos tiene su propio lock.
///
/// Los tres locks se toman de a uno y nunca anidados, por lo que no hay orden de locks que
/// respetar ni deadlock posible.
///
/// # Cierre
///
/// Al soltar el notificador se marca el cierre, se suelta el emisor (así los hilos ven la
/// cola cerrada cuando se vacía) y se espera a que terminen. Cada mail pendiente recibe un
/// último intento; el que falle queda en el registro, de modo que ninguno se pierde sin
/// rastro y cerrar no se cuelga aunque el servicio esté caído.
///
/// Cerrar espera a que terminen los envíos que ya están en curso: un notificador interno
/// que nunca vuelve (sin timeout) impediría cerrar. `NotificadorMailTcp` siempre tiene timeout.
pub struct NotificadorMailEnCola {
    emisor: Option<SyncSender<SolicitudMailJson>>,
    hilos: Vec<JoinHandle<()>>,
    cerrando: Arc<Mutex<bool>>,
    registro: Arc<RegistroMailsFallidos>,
}

impl NotificadorMailEnCola {
    /// Crea la cola y arranca sus hilos. Falla si la configuración no es válida o si no se
    /// puede crear un hilo.
    pub fn nuevo(
        interno: Arc<dyn NotificadorMail>,
        config: ConfiguracionColaMail,
    ) -> Result<Self, String> {
        config.validar()?;

        let (emisor, receptor) = sync_channel(config.capacidad);
        let receptor = Arc::new(Mutex::new(receptor));
        let cerrando = Arc::new(Mutex::new(false));
        let registro = Arc::new(RegistroMailsFallidos::nuevo(config.ruta_fallidos.clone()));

        let mut hilos = Vec::with_capacity(config.hilos);
        for numero in 0..config.hilos {
            let receptor = Arc::clone(&receptor);
            let interno = Arc::clone(&interno);
            let cerrando = Arc::clone(&cerrando);
            let registro = Arc::clone(&registro);
            let config = config.clone();
            let hilo = thread::Builder::new()
                .name(format!("mail-{numero}"))
                .spawn(move || consumir(&receptor, interno.as_ref(), &cerrando, &registro, &config))
                .map_err(|error| format!("No se pudo crear el hilo de mails {numero}: {error}"))?;
            hilos.push(hilo);
        }

        Ok(Self {
            emisor: Some(emisor),
            hilos,
            cerrando,
            registro,
        })
    }
}

impl NotificadorMail for NotificadorMailEnCola {
    fn notificar(&self, solicitud: &SolicitudMailJson) -> ResultadoNotificacion {
        let Some(emisor) = &self.emisor else {
            return ResultadoNotificacion::Fallido {
                motivo: String::from("La cola de mails está cerrada"),
            };
        };

        match emisor.try_send(solicitud.clone()) {
            Ok(()) => ResultadoNotificacion::Encolado,
            Err(TrySendError::Full(descartado)) => {
                self.registro.registrar(&descartado, "cola llena");
                ResultadoNotificacion::Fallido {
                    motivo: String::from("La cola de mails está llena"),
                }
            }
            Err(TrySendError::Disconnected(descartado)) => {
                self.registro.registrar(&descartado, "cola cerrada");
                ResultadoNotificacion::Fallido {
                    motivo: String::from("La cola de mails está cerrada"),
                }
            }
        }
    }
}

impl Drop for NotificadorMailEnCola {
    fn drop(&mut self) {
        if let Ok(mut cerrando) = self.cerrando.lock() {
            *cerrando = true;
        }
        // Soltar el emisor antes del `join`: si no, los hilos esperarían mails para siempre.
        self.emisor.take();
        for hilo in self.hilos.drain(..) {
            let _ = hilo.join();
        }
    }
}

/// Bucle de un hilo: toma mails de la cola y los envía hasta que la cola se cierra.
fn consumir(
    receptor: &Mutex<Receiver<SolicitudMailJson>>,
    interno: &dyn NotificadorMail,
    cerrando: &Mutex<bool>,
    registro: &RegistroMailsFallidos,
    config: &ConfiguracionColaMail,
) {
    loop {
        // El lock del receptor se mantiene solo mientras se espera el próximo mail y se
        // suelta al terminar este bloque, antes del envío.
        let solicitud = {
            let Ok(receptor) = receptor.lock() else {
                return;
            };
            match receptor.recv() {
                Ok(solicitud) => solicitud,
                Err(_) => return,
            }
        };
        enviar_con_reintentos(&solicitud, interno, cerrando, registro, config);
    }
}

/// Intenta enviar un mail hasta `intentos_maximos` veces y, si no se logra, lo registra.
///
/// Entre un intento y el siguiente espera `espera_inicial`, duplicando la espera cada vez.
/// Si la cola se está cerrando, el mail no recibe más intentos: se registra de inmediato.
fn enviar_con_reintentos(
    solicitud: &SolicitudMailJson,
    interno: &dyn NotificadorMail,
    cerrando: &Mutex<bool>,
    registro: &RegistroMailsFallidos,
    config: &ConfiguracionColaMail,
) {
    let mut espera = config.espera_inicial;
    let mut ultimo_motivo = String::new();

    for intento in 1..=config.intentos_maximos {
        match interno.notificar(solicitud) {
            ResultadoNotificacion::Entregado | ResultadoNotificacion::Encolado => return,
            ResultadoNotificacion::Fallido { motivo } => ultimo_motivo = motivo,
        }
        if esta_cerrando(cerrando) {
            break;
        }
        if intento < config.intentos_maximos {
            thread::sleep(espera);
            espera = espera.saturating_mul(2);
        }
    }

    registro.registrar(solicitud, &ultimo_motivo);
}

/// Indica si se pidió cerrar la cola. Con la marca envenenada se asume que sí.
fn esta_cerrando(cerrando: &Mutex<bool>) -> bool {
    cerrando.lock().map(|marca| *marca).unwrap_or(true)
}
