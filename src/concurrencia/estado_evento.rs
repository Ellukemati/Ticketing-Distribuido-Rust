//! Estado completo de un evento, sin sincronización, para que las variantes lo envuelvan.
//!
//! Agrupa el [`Evento`] con los tickets que se emitieron para él. No tiene locks: `sugerir`
//! recibe `&self` y las operaciones que mutan reciben `&mut self`, así que la exclusión mutua
//! la aporta quien lo envuelva (un `Mutex`, un hilo dueño con `mpsc`, etc.). Toda variante
//! ejecuta exactamente esta lógica, por lo que solo difieren en la sincronización.

use crate::dominio::error_reserva::ErrorReserva;
use crate::dominio::evento::Evento;
use crate::dominio::resultado_reserva::ResultadoReserva;
use crate::dominio::resumen_evento::ResumenEvento;
use crate::dominio::sugerencia::Sugerencia;
use crate::dominio::ticket::Ticket;
use crate::dominio::PedidoId;
use std::collections::HashMap;

/// Un [`Evento`] junto con sus tickets emitidos, indexados por `ticket_id`.
///
/// Los tickets viven acá porque `validar_ingreso` ya conoce el evento: así ninguna operación
/// necesita más de un lock. También lleva la cuenta de los tickets ya usados, para informar
/// cuántas personas ingresaron sin recorrer todos los tickets.
#[derive(Debug, Clone)]
pub struct EstadoEvento {
    evento: Evento,
    tickets: HashMap<String, Ticket>,
    ingresados: usize,
}

impl EstadoEvento {
    /// Envuelve `evento` sin tickets emitidos.
    pub fn nuevo(evento: Evento) -> Self {
        Self {
            evento,
            tickets: HashMap::new(),
            ingresados: 0,
        }
    }

    /// Evento subyacente, de solo lectura.
    pub fn evento(&self) -> &Evento {
        &self.evento
    }

    /// Evento subyacente, mutable para operaciones transaccionales internas.
    pub(crate) fn evento_mut(&mut self) -> &mut Evento {
        &mut self.evento
    }

    /// Desarma el estado en su [`Evento`] y sus tickets recuperados para motores que sincronizan
    /// ambos dominios por separado.
    pub(crate) fn en_partes(self) -> (Evento, HashMap<String, Ticket>) {
        (self.evento, self.tickets)
    }

    /// Resume la disponibilidad del evento en el instante `ahora`.
    ///
    /// Ver [`Evento::resumen`].
    pub fn resumen(&self, ahora: u64) -> ResumenEvento {
        self.evento.resumen(ahora, self.ingresados)
    }

    /// Propone `cantidad` asientos libres, idealmente contiguos, sin reservarlos.
    ///
    /// Ver [`Evento::sugerir_asientos`].
    pub fn sugerir(&self, cantidad: usize, ahora: u64) -> Result<Sugerencia, ErrorReserva> {
        self.evento.sugerir_asientos(cantidad, ahora)
    }

    /// Reserva (todo o nada) los asientos para `pedido` hasta `ahora + ttl_ms`.
    ///
    /// Es idempotente por pedido. Devuelve los asientos ordenados de menor a mayor.
    /// Ver [`Evento::reservar`].
    pub fn reservar(
        &mut self,
        pedido: PedidoId,
        asientos: &[u32],
        ahora: u64,
        ttl_ms: u64,
    ) -> Result<ResultadoReserva, ErrorReserva> {
        let vence = self.evento.reservar(pedido, asientos, ahora, ttl_ms)?;
        let mut ordenados = asientos.to_vec();
        ordenados.sort_unstable();
        Ok(ResultadoReserva {
            pedido,
            evento_id: self.evento.id(),
            asientos: ordenados,
            vence,
        })
    }

    /// Reserva (todo o nada) los asientos para `pedido` guardando además `cliente_id` y `monto`.
    pub fn reservar_con_datos(
        &mut self,
        pedido: PedidoId,
        asientos: &[u32],
        cliente_id: u32,
        monto: u64,
        ahora: u64,
        ttl_ms: u64,
    ) -> Result<ResultadoReserva, ErrorReserva> {
        let vence = self
            .evento
            .reservar_con_datos(pedido, asientos, cliente_id, monto, ahora, ttl_ms)?;
        let mut ordenados = asientos.to_vec();
        ordenados.sort_unstable();
        Ok(ResultadoReserva {
            pedido,
            evento_id: self.evento.id(),
            asientos: ordenados,
            vence,
        })
    }

    /// Registra los tickets emitidos de `pedido` tras una confirmación completada en dos fases.
    pub(crate) fn registrar_tickets_confirmados(&mut self, pedido: PedidoId, asientos: &[u32]) {
        let evento_id = self.evento.id();
        for &asiento in asientos {
            let ticket = Ticket::emitir(evento_id, asiento, pedido);
            self.tickets
                .entry(ticket.ticket_id.clone())
                .or_insert(ticket);
        }
    }

    /// Confirma la compra de `pedido`, emite un ticket por asiento y cierra la reserva activa.
    ///
    /// Si el evento rechaza la confirmación (por ejemplo, si el pedido ya se confirmó o no tiene
    /// una reserva activa), no se emite ningún ticket.
    pub fn confirmar(&mut self, pedido: PedidoId) -> Result<Vec<Ticket>, ErrorReserva> {
        let asientos = self.evento.confirmar(pedido)?;
        let evento_id = self.evento.id();
        Ok(asientos
            .into_iter()
            .map(|asiento| {
                let ticket = Ticket::emitir(evento_id, asiento, pedido);
                self.tickets
                    .entry(ticket.ticket_id.clone())
                    .or_insert(ticket)
                    .clone()
            })
            .collect())
    }

    /// Libera la reserva activa de `pedido`. No altera asientos ya vendidos.
    ///
    /// Ver [`Evento::liberar`].
    pub fn liberar(&mut self, pedido: PedidoId) -> Result<(), ErrorReserva> {
        self.evento.liberar(pedido)
    }

    /// Indica si `ticket_id` existe y todavía no fue utilizado, sin consumirlo.
    ///
    /// Permite a [`MotorConWal`](crate::persistencia::MotorConWal) verificar la validez del
    /// ticket bajo su lock por evento y persistir/replicar en WAL **antes** de marcarlo como
    /// usado en RAM (verdadero Write-Ahead).
    pub fn puede_ingresar(&self, ticket_id: &str) -> bool {
        self.tickets
            .get(ticket_id)
            .is_some_and(|ticket| !ticket.usado)
    }

    /// Consume el ticket si existe y no se usó. Devuelve `false` si no existe o ya se usó.
    ///
    /// La comprobación, el marcado y la cuenta de ingresados son una sola operación sobre
    /// `&mut self`, así que con exclusión mutua dos molinetes nunca pueden aceptar el mismo
    /// ticket y la cuenta siempre coincide con los tickets usados.
    pub fn validar_ingreso(&mut self, ticket_id: &str) -> bool {
        match self.tickets.get_mut(ticket_id) {
            Some(ticket) if !ticket.usado => {
                ticket.usado = true;
                self.ingresados += 1;
                true
            }
            _ => false,
        }
    }
}
