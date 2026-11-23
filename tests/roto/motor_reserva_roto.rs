//! Motor de reserva con defectos de concurrencia deliberados.
//!
//! Existe solo para comprobar que los casos de `tests/comun` detectan errores reales: un
//! test que nunca falla no demuestra nada. Con [`Defecto::Ninguno`] es igual al mock; con
//! los demás, rompe una operación puntual. Cada defecto ensancha la ventana de la carrera
//! con una pausa (`ensanchar_ventana`): `yield_now` casi nunca cede la CPU cuando hay
//! núcleos libres, y con eso la detección dependía del azar (K5 fallaba en ~30 % de las
//! corridas). Lo que se prueba es la capacidad de detección de los casos, no la
//! probabilidad de que la carrera ocurra sola.

use super::defecto::Defecto;
use std::collections::HashMap;
use std::sync::RwLock;
use std::thread;
use std::time::Duration;
use tp_besteffort::constantes::TTL_RESERVA_MS_DEFAULT;
use tp_besteffort::dominio::{
    ErrorReserva, Evento, MotorReserva, PedidoId, ResultadoReserva, ResumenEvento, Sugerencia,
    Ticket,
};

/// Duración por omisión de la pausa que abre la ventana de la carrera en cada defecto.
const VENTANA_DE_CARRERA: Duration = Duration::from_millis(5);

/// Motor con la misma estructura que `MotorReservaMock` y un [`Defecto`] a elección.
pub struct MotorReservaRoto {
    defecto: Defecto,
    ventana: Duration,
    eventos: RwLock<HashMap<u32, Evento>>,
    tickets: RwLock<HashMap<String, Ticket>>,
}

impl MotorReservaRoto {
    /// Crea un motor sin eventos que se comportará según `defecto`.
    pub fn nuevo(defecto: Defecto) -> Self {
        Self::con_ventana(defecto, VENTANA_DE_CARRERA)
    }

    /// Igual que [`MotorReservaRoto::nuevo`], con una `ventana` de carrera propia.
    ///
    /// Una ventana corta sirve cuando se hacen muchas llamadas (cada una duerme la ventana).
    pub fn con_ventana(defecto: Defecto, ventana: Duration) -> Self {
        Self {
            defecto,
            ventana,
            eventos: RwLock::new(HashMap::new()),
            tickets: RwLock::new(HashMap::new()),
        }
    }

    /// Agrega un evento al catálogo.
    pub fn agregar_evento(&self, evento: Evento) -> Result<(), ErrorReserva> {
        self.eventos.write()?.insert(evento.id(), evento);
        Ok(())
    }

    /// Duerme la ventana de la carrera para que los demás hilos entren en la sección que se pisa.
    fn ensanchar_ventana(&self) {
        thread::sleep(self.ventana);
    }

    /// Reserva sobre una copia del evento y la escribe de vuelta ([`Defecto::ActualizacionPerdida`]).
    fn reservar_sobre_copia(
        &self,
        evento_id: u32,
        asientos: &[u32],
        pedido: PedidoId,
        ahora: u64,
    ) -> Result<u64, ErrorReserva> {
        let mut copia = self
            .eventos
            .read()?
            .get(&evento_id)
            .ok_or(ErrorReserva::EventoInexistente(evento_id))?
            .clone();
        let vence = copia.reservar(pedido, asientos, ahora, TTL_RESERVA_MS_DEFAULT)?;
        // Entre la lectura y la escritura otros hilos pueden haber reservado lo mismo.
        self.ensanchar_ventana();
        self.eventos.write()?.insert(evento_id, copia);
        Ok(vence)
    }

    /// Valida un ingreso comprobando y marcando en dos pasos ([`Defecto::ValidarNoAtomico`]).
    fn validar_en_dos_pasos(&self, evento_id: u32, ticket_id: &str) -> Result<bool, ErrorReserva> {
        let valido = self
            .tickets
            .read()?
            .get(ticket_id)
            .is_some_and(|t| t.evento_id == evento_id && !t.usado);
        if !valido {
            return Ok(false);
        }
        // Otro molinete puede haber pasado la misma comprobación.
        self.ensanchar_ventana();
        if let Some(ticket) = self.tickets.write()?.get_mut(ticket_id) {
            ticket.usado = true;
        }
        Ok(true)
    }
}

impl MotorReserva for MotorReservaRoto {
    fn listar_eventos(&self, ahora: u64) -> Result<Vec<ResumenEvento>, ErrorReserva> {
        let eventos = self.eventos.read()?;
        let tickets = self.tickets.read()?;
        let mut resumenes: Vec<ResumenEvento> = eventos
            .values()
            .map(|evento| {
                let ingresados = tickets
                    .values()
                    .filter(|t| t.evento_id == evento.id() && t.usado)
                    .count();
                evento.resumen(ahora, ingresados)
            })
            .collect();
        resumenes.sort_unstable_by_key(|resumen| resumen.evento_id);
        Ok(resumenes)
    }

    fn sugerir_asientos(
        &self,
        evento_id: u32,
        cantidad: usize,
        ahora: u64,
    ) -> Result<Sugerencia, ErrorReserva> {
        self.eventos
            .read()?
            .get(&evento_id)
            .ok_or(ErrorReserva::EventoInexistente(evento_id))?
            .sugerir_asientos(cantidad, ahora)
    }

    fn reservar_asientos(
        &self,
        evento_id: u32,
        asientos: &[u32],
        pedido: PedidoId,
        ahora: u64,
    ) -> Result<ResultadoReserva, ErrorReserva> {
        let vence = if self.defecto == Defecto::ActualizacionPerdida {
            self.reservar_sobre_copia(evento_id, asientos, pedido, ahora)?
        } else {
            self.eventos
                .write()?
                .get_mut(&evento_id)
                .ok_or(ErrorReserva::EventoInexistente(evento_id))?
                .reservar(pedido, asientos, ahora, TTL_RESERVA_MS_DEFAULT)?
        };

        let mut asientos = asientos.to_vec();
        asientos.sort_unstable();
        Ok(ResultadoReserva {
            pedido,
            evento_id,
            asientos,
            vence,
        })
    }

    fn confirmar_reserva(
        &self,
        evento_id: u32,
        pedido: PedidoId,
    ) -> Result<Vec<Ticket>, ErrorReserva> {
        // Orden de locks: primero `eventos`, después `tickets`.
        let mut eventos = self.eventos.write()?;
        let mut tickets = self.tickets.write()?;
        let asientos = eventos
            .get_mut(&evento_id)
            .ok_or(ErrorReserva::EventoInexistente(evento_id))?
            .confirmar(pedido)?;

        Ok(asientos
            .into_iter()
            .map(|asiento| {
                let ticket = Ticket::emitir(evento_id, asiento, pedido);
                tickets
                    .entry(ticket.ticket_id.clone())
                    .or_insert(ticket)
                    .clone()
            })
            .collect())
    }

    fn liberar_reserva(&self, evento_id: u32, pedido: PedidoId) -> Result<(), ErrorReserva> {
        // Con este defecto se toma `tickets` antes que `eventos`: orden inverso al de confirmar.
        let _tickets = if self.defecto == Defecto::LocksInvertidos {
            let guarda = self.tickets.write()?;
            self.ensanchar_ventana();
            Some(guarda)
        } else {
            None
        };
        self.eventos
            .write()?
            .get_mut(&evento_id)
            .ok_or(ErrorReserva::EventoInexistente(evento_id))?
            .liberar(pedido)
    }

    fn validar_ingreso(
        &self,
        evento_id: u32,
        ticket_id: &str,
        _molinete_id: u32,
    ) -> Result<bool, ErrorReserva> {
        if self.defecto == Defecto::ValidarNoAtomico {
            return self.validar_en_dos_pasos(evento_id, ticket_id);
        }
        match self.tickets.write()?.get_mut(ticket_id) {
            Some(ticket) if ticket.evento_id == evento_id && !ticket.usado => {
                ticket.usado = true;
                Ok(true)
            }
            _ => Ok(false),
        }
    }
}
