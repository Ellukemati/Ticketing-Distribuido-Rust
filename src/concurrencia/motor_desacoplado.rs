//! Motor de reservas con molinetes *lock-free* desacoplados del inventario de asientos.
//!
//! A diferencia de [`MotorMutex`](super::MotorMutex), donde un único `Mutex<EstadoEvento>`
//! serializa ventas y molinetes juntos, este motor separa ambos dominios por evento:
//!
//! - **Asientos y reservas activas:** protegidos por un `Mutex<Evento>` por evento.
//! - **Tickets y molinetes:** almacenados en un [`RegistroTickets`] completamente *lock-free*
//!   (arreglos atómicos por asiento), de modo que `puede_ingresar` y `validar_ingreso` jamás
//!   toman el lock de asientos ni bloquean a otros molinetes ni a las compras.

use crate::concurrencia::estado_evento::EstadoEvento;
use crate::concurrencia::registro_tickets::RegistroTickets;
use crate::constantes::TTL_RESERVA_MS_DEFAULT;
use crate::dominio::error_reserva::ErrorReserva;
use crate::dominio::evento::Evento;
use crate::dominio::motor_reserva::MotorReserva;
use crate::dominio::resultado_reserva::ResultadoReserva;
use crate::dominio::resumen_evento::ResumenEvento;
use crate::dominio::sugerencia::Sugerencia;
use crate::dominio::ticket::Ticket;
use crate::dominio::PedidoId;
use std::collections::HashMap;
use std::sync::Mutex;

/// Motor de reservas que desacopla el inventario de asientos (`Mutex<Evento>`) de la validación
/// de tickets en molinetes ([`RegistroTickets`] *lock-free*).
///
/// # Propiedades de concurrencia
/// - **Molinetes sin locks:** `puede_ingresar` y `validar_ingreso` operan directamente sobre
///   atómicos de [`RegistroTickets`], sin tocar `Mutex<Evento>`.
/// - **Sin ventana inconsistente al confirmar:** los tickets se habilitan en [`RegistroTickets`]
///   dentro de `confirmar_reserva` (operación atómica infalible sin locks ni alocaciones) antes
///   de soltar el `Mutex<Evento>`.
/// - **Sin deadlock:** nunca se adquiere más de un lock por operación (se rompe *Hold and Wait*).
/// - **Foto coherente (`ingresados <= vendidos`):** `listar_eventos` lee `tickets.ingresados()`
///   **antes** de tomar el `Mutex<Evento>`. Como ambos contadores son monotónicos y ningún ticket
///   se habilita antes de confirmarse la venta, `ingresados` nunca supera a `vendidos`.
pub struct MotorDesacoplado {
    eventos: HashMap<u32, (Mutex<Evento>, RegistroTickets)>,
    ttl_reserva_ms: u64,
}

impl MotorDesacoplado {
    /// Crea un motor con `eventos`, todos sin asientos vendidos ni tickets emitidos.
    ///
    /// Si dos eventos tienen el mismo id, queda el último.
    pub fn nuevo(eventos: Vec<Evento>) -> Self {
        Self::desde_estados(eventos.into_iter().map(EstadoEvento::nuevo).collect())
    }

    /// Crea un motor con `estados` ya construidos, por ejemplo recuperados de un WAL.
    ///
    /// Conserva asientos reservados y vendidos, tickets emitidos y cuáles ya fueron usados en un
    /// molinete. Si dos estados tienen el mismo id, queda el último.
    pub fn desde_estados(estados: Vec<EstadoEvento>) -> Self {
        let eventos = estados
            .into_iter()
            .map(|estado| {
                let (evento, tickets_recuperados) = estado.en_partes();
                let evento_id = evento.id();
                let capacidad = evento.cantidad_asientos();
                let registro = RegistroTickets::desde_tickets(
                    evento_id,
                    capacidad,
                    tickets_recuperados.values(),
                );
                (evento_id, (Mutex::new(evento), registro))
            })
            .collect();
        Self {
            eventos,
            ttl_reserva_ms: TTL_RESERVA_MS_DEFAULT,
        }
    }

    /// Configura el TTL (en milisegundos) aplicado a las nuevas reservas temporales.
    pub fn con_ttl_ms(mut self, ttl_ms: u64) -> Self {
        self.ttl_reserva_ms = ttl_ms;
        self
    }

    /// Par `(asientos, registro_tickets)` del evento, o `EventoInexistente` si no está en el catálogo.
    fn entrada(&self, evento_id: u32) -> Result<&(Mutex<Evento>, RegistroTickets), ErrorReserva> {
        self.eventos
            .get(&evento_id)
            .ok_or(ErrorReserva::EventoInexistente(evento_id))
    }
}

impl MotorReserva for MotorDesacoplado {
    /// Resume cada evento leyendo `ingresados` **antes** de tomar el lock de asientos, lo que
    /// garantiza `ingresados <= vendidos` sin compartir lock entre ambos dominios.
    fn listar_eventos(&self, ahora: u64) -> Result<Vec<ResumenEvento>, ErrorReserva> {
        let mut resumenes = Vec::with_capacity(self.eventos.len());
        for (asientos, tickets) in self.eventos.values() {
            let ingresados = tickets.ingresados();
            let resumen = asientos.lock()?.resumen(ahora, ingresados);
            resumenes.push(resumen);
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
        self.entrada(evento_id)?
            .0
            .lock()?
            .sugerir_asientos(cantidad, ahora)
    }

    fn reservar_asientos(
        &self,
        evento_id: u32,
        asientos: &[u32],
        pedido: PedidoId,
        ahora: u64,
    ) -> Result<ResultadoReserva, ErrorReserva> {
        let vence = self.entrada(evento_id)?.0.lock()?.reservar(
            pedido,
            asientos,
            ahora,
            self.ttl_reserva_ms,
        )?;
        let mut ordenados = asientos.to_vec();
        ordenados.sort_unstable();
        Ok(ResultadoReserva {
            pedido,
            evento_id,
            asientos: ordenados,
            vence,
        })
    }

    fn confirmar_reserva(
        &self,
        evento_id: u32,
        pedido: PedidoId,
    ) -> Result<Vec<Ticket>, ErrorReserva> {
        let (asientos_lock, tickets) = self.entrada(evento_id)?;
        let asientos = {
            let mut evento = asientos_lock.lock()?;
            let asientos = evento.confirmar(pedido)?;
            // Emitir en `RegistroTickets` son dos escrituras atómicas infalibles por asiento:
            // se publican antes de soltar el lock para que nunca exista un asiento `Vendido`
            // sin su ticket habilitado, y las alocaciones de `Ticket` quedan fuera del lock.
            for &asiento in &asientos {
                tickets.emitir(asiento, pedido);
            }
            asientos
        };
        Ok(asientos
            .into_iter()
            .map(|asiento| Ticket::emitir(evento_id, asiento, pedido))
            .collect())
    }

    fn liberar_reserva(&self, evento_id: u32, pedido: PedidoId) -> Result<(), ErrorReserva> {
        self.entrada(evento_id)?.0.lock()?.liberar(pedido)
    }

    /// Consulta *lock-free* sin tocar el `Mutex` de asientos.
    fn puede_ingresar(&self, evento_id: u32, ticket_id: &str) -> Result<bool, ErrorReserva> {
        match self.eventos.get(&evento_id) {
            Some((_, tickets)) => Ok(tickets.puede_ingresar(ticket_id)),
            None => Ok(false),
        }
    }

    /// Validación *lock-free* en molinete: nunca toma el `Mutex` de asientos ni frena ventas.
    fn validar_ingreso(
        &self,
        evento_id: u32,
        ticket_id: &str,
        _molinete_id: u32,
    ) -> Result<bool, ErrorReserva> {
        match self.eventos.get(&evento_id) {
            Some((_, tickets)) => Ok(tickets.validar_ingreso(ticket_id)),
            None => Ok(false),
        }
    }
}
