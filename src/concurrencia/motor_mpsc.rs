//! Motor de reservas con un hilo dueño por evento y paso de mensajes por canales `mpsc`.
//!
//! Diseño en `docs/diseno/05_diseno_variantes_concurrencia.md`, sección 4.2.

use crate::concurrencia::comando_evento::ComandoEvento;
use crate::concurrencia::estado_evento::EstadoEvento;
use crate::constantes::{CAPACIDAD_BUZON_EVENTO, TTL_RESERVA_MS_DEFAULT};
use crate::dominio::error_reserva::ErrorReserva;
use crate::dominio::evento::Evento;
use crate::dominio::motor_reserva::MotorReserva;
use crate::dominio::resultado_reserva::ResultadoReserva;
use crate::dominio::resumen_evento::ResumenEvento;
use crate::dominio::sugerencia::Sugerencia;
use crate::dominio::ticket::Ticket;
use crate::dominio::PedidoId;
use std::collections::HashMap;
use std::sync::mpsc::{self, Receiver, Sender, SyncSender};
use std::thread::{self, JoinHandle};

/// Motor de reservas donde cada evento tiene un hilo que es el único dueño de su estado.
///
/// Los llamadores no tocan el [`EstadoEvento`]: le mandan un [`ComandoEvento`] al dueño por un
/// canal acotado (`sync_channel`) y esperan la respuesta por otro. La exclusión mutua sale de que
/// el dueño atiende un mensaje a la vez, en orden de llegada (FIFO). El catálogo se fija al construirlo.
///
/// **Sin deadlock:** el dueño nunca espera a un llamador (solo responde por un canal dedicado
/// cuyo envío no bloquea). Los llamadores esperan al dueño, pero el dueño no espera a nadie,
/// así que no hay ciclo de espera.
pub struct MotorMpsc {
    duenos: HashMap<u32, SyncSender<ComandoEvento>>,
    hilos: Vec<JoinHandle<()>>,
}

impl MotorMpsc {
    /// Crea un motor con `eventos`, todos sin asientos vendidos ni tickets emitidos, y lanza
    /// un hilo dueño por cada uno.
    ///
    /// Si dos eventos tienen el mismo id, queda el último; el hilo del anterior termina solo
    /// porque se suelta su único emisor.
    pub fn nuevo(eventos: Vec<Evento>) -> Self {
        Self::desde_estados(eventos.into_iter().map(EstadoEvento::nuevo).collect())
    }

    /// Crea un motor con `estados` ya construidos, por ejemplo recuperados de un WAL, y lanza
    /// un hilo dueño por cada uno.
    ///
    /// Cada hilo recibe su estado por movimiento y pasa a ser su único dueño: conserva los
    /// asientos reservados y vendidos, los tickets emitidos y cuáles ya se usaron. Si dos
    /// estados tienen el mismo id, queda el último, con la misma salvedad que en
    /// [`nuevo`](Self::nuevo).
    pub fn desde_estados(estados: Vec<EstadoEvento>) -> Self {
        Self::desde_estados_con_ttl(estados, TTL_RESERVA_MS_DEFAULT)
    }

    /// Igual que [`desde_estados`](Self::desde_estados), configurando el TTL (en ms) de reservas.
    pub fn desde_estados_con_ttl(estados: Vec<EstadoEvento>, ttl_ms: u64) -> Self {
        let mut duenos = HashMap::new();
        let mut hilos = Vec::with_capacity(estados.len());
        for estado in estados {
            let evento_id = estado.evento().id();
            let (emisor, buzon) = mpsc::sync_channel(CAPACIDAD_BUZON_EVENTO);
            hilos.push(thread::spawn(move || atender(estado, buzon, ttl_ms)));
            duenos.insert(evento_id, emisor);
        }
        Self { duenos, hilos }
    }

    /// Envía el comando que arma `comando` al dueño del evento y espera su respuesta.
    ///
    /// Falla con `EventoInexistente` si el evento no está en el catálogo.
    fn pedir<T>(
        &self,
        evento_id: u32,
        comando: impl FnOnce(Sender<T>) -> ComandoEvento,
    ) -> Result<T, ErrorReserva> {
        let dueno = self
            .duenos
            .get(&evento_id)
            .ok_or(ErrorReserva::EventoInexistente(evento_id))?;
        enviar_y_esperar(dueno, comando)
    }
}

/// Bucle del hilo dueño: atiende un comando a la vez hasta que se cierran todos los emisores.
fn atender(mut estado: EstadoEvento, buzon: Receiver<ComandoEvento>, ttl_ms: u64) {
    while let Ok(comando) = buzon.recv() {
        // Si el llamador abandonó la espera, el envío de la respuesta falla y no hay a
        // quién avisar: se ignora.
        match comando {
            ComandoEvento::Resumir { ahora, respuesta } => {
                let _ = respuesta.send(estado.resumen(ahora));
            }
            ComandoEvento::Sugerir {
                cantidad,
                ahora,
                respuesta,
            } => {
                let _ = respuesta.send(estado.sugerir(cantidad, ahora));
            }
            ComandoEvento::Reservar {
                pedido,
                asientos,
                ahora,
                respuesta,
            } => {
                let _ = respuesta.send(estado.reservar(pedido, &asientos, ahora, ttl_ms));
            }
            ComandoEvento::Confirmar { pedido, respuesta } => {
                let _ = respuesta.send(estado.confirmar(pedido));
            }
            ComandoEvento::Liberar { pedido, respuesta } => {
                let _ = respuesta.send(estado.liberar(pedido));
            }
            ComandoEvento::PuedeIngresar {
                ticket_id,
                respuesta,
            } => {
                let _ = respuesta.send(estado.puede_ingresar(&ticket_id));
            }
            ComandoEvento::ValidarIngreso {
                ticket_id,
                respuesta,
            } => {
                let _ = respuesta.send(estado.validar_ingreso(&ticket_id));
            }
        }
    }
}

/// Crea el canal de respuesta, envía el comando al dueño y espera lo que conteste.
///
/// Devuelve `CanalCerrado` si el dueño ya no recibe mensajes o si se pierde sin responder
/// (por ejemplo, porque entró en pánico).
fn enviar_y_esperar<T>(
    dueno: &SyncSender<ComandoEvento>,
    comando: impl FnOnce(Sender<T>) -> ComandoEvento,
) -> Result<T, ErrorReserva> {
    let (respuesta, espera) = mpsc::channel();
    dueno
        .send(comando(respuesta))
        .map_err(|_| ErrorReserva::CanalCerrado)?;
    espera.recv().map_err(|_| ErrorReserva::CanalCerrado)
}

impl Drop for MotorMpsc {
    /// Cierra el motor: suelta los emisores y espera a que terminen los hilos dueños.
    ///
    /// El orden importa: sin emisores, el `recv` de cada dueño termina y el hilo sale. Si se
    /// esperara a los hilos antes de soltar los emisores, el `join` no terminaría nunca.
    fn drop(&mut self) {
        self.duenos.clear();
        for hilo in self.hilos.drain(..) {
            // Un dueño que entró en pánico devuelve `Err`: ya no hay nada que recuperar.
            let _ = hilo.join();
        }
    }
}

impl MotorReserva for MotorMpsc {
    /// Envía el pedido de resumen en paralelo (fan-out) a todos los hilos dueños y luego
    /// recolecta sus respuestas ordenadas por `evento_id`.
    fn listar_eventos(&self, ahora: u64) -> Result<Vec<ResumenEvento>, ErrorReserva> {
        let mut esperas = Vec::with_capacity(self.duenos.len());
        for dueno in self.duenos.values() {
            let (respuesta, espera) = mpsc::channel();
            dueno
                .send(ComandoEvento::Resumir { ahora, respuesta })
                .map_err(|_| ErrorReserva::CanalCerrado)?;
            esperas.push(espera);
        }
        let mut resumenes = Vec::with_capacity(esperas.len());
        for espera in esperas {
            resumenes.push(espera.recv().map_err(|_| ErrorReserva::CanalCerrado)?);
        }
        resumenes.sort_unstable_by_key(|resumen| resumen.evento_id);
        Ok(resumenes)
    }

    fn sugerir_asientos(
        &self,
        evento_id: u32,
        cantidad: usize,
        ahora: u64,
    ) -> Result<Sugerencia, ErrorReserva> {
        self.pedir(evento_id, |respuesta| ComandoEvento::Sugerir {
            cantidad,
            ahora,
            respuesta,
        })?
    }

    fn reservar_asientos(
        &self,
        evento_id: u32,
        asientos: &[u32],
        pedido: PedidoId,
        ahora: u64,
    ) -> Result<ResultadoReserva, ErrorReserva> {
        self.pedir(evento_id, |respuesta| ComandoEvento::Reservar {
            pedido,
            asientos: asientos.to_vec(),
            ahora,
            respuesta,
        })?
    }

    fn confirmar_reserva(
        &self,
        evento_id: u32,
        pedido: PedidoId,
    ) -> Result<Vec<Ticket>, ErrorReserva> {
        self.pedir(evento_id, |respuesta| ComandoEvento::Confirmar {
            pedido,
            respuesta,
        })?
    }

    fn liberar_reserva(&self, evento_id: u32, pedido: PedidoId) -> Result<(), ErrorReserva> {
        self.pedir(evento_id, |respuesta| ComandoEvento::Liberar {
            pedido,
            respuesta,
        })?
    }

    /// Consulta sin consumir si el ticket existe y todavía no se usó en `evento_id`.
    fn puede_ingresar(&self, evento_id: u32, ticket_id: &str) -> Result<bool, ErrorReserva> {
        match self.duenos.get(&evento_id) {
            Some(dueno) => enviar_y_esperar(dueno, |respuesta| ComandoEvento::PuedeIngresar {
                ticket_id: ticket_id.to_owned(),
                respuesta,
            }),
            None => Ok(false),
        }
    }

    /// Un evento inexistente devuelve `Ok(false)`, igual que un ticket que no existe.
    fn validar_ingreso(
        &self,
        evento_id: u32,
        ticket_id: &str,
        _molinete_id: u32,
    ) -> Result<bool, ErrorReserva> {
        match self.duenos.get(&evento_id) {
            Some(dueno) => enviar_y_esperar(dueno, |respuesta| ComandoEvento::ValidarIngreso {
                ticket_id: ticket_id.to_owned(),
                respuesta,
            }),
            None => Ok(false),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Comando cualquiera, solo para probar el envío y la espera.
    fn validar(respuesta: Sender<bool>) -> ComandoEvento {
        ComandoEvento::ValidarIngreso {
            ticket_id: "EV1-S1-P1".to_owned(),
            respuesta,
        }
    }

    /// Canal1: si el dueño ya no recibe mensajes, el pedido falla con `CanalCerrado`.
    #[test]
    fn canal1_un_dueno_que_ya_no_recibe_devuelve_canal_cerrado() {
        let (emisor, buzon) = mpsc::sync_channel(4);
        drop(buzon);

        assert_eq!(
            enviar_y_esperar(&emisor, validar),
            Err(ErrorReserva::CanalCerrado)
        );
    }

    /// Canal2: si el dueño recibe el comando pero se pierde sin responder, el llamador no
    /// queda esperando para siempre: recibe `CanalCerrado`.
    #[test]
    fn canal2_un_dueno_que_muere_sin_responder_devuelve_canal_cerrado() {
        let (emisor, buzon) = mpsc::sync_channel::<ComandoEvento>(4);
        let dueno = thread::spawn(move || {
            // Recibe el comando y lo descarta sin contestar: se suelta su canal de respuesta.
            let _ = buzon.recv();
        });

        let resultado = enviar_y_esperar(&emisor, validar);

        assert_eq!(resultado, Err(ErrorReserva::CanalCerrado));
        assert!(dueno.join().is_ok());
    }
}
