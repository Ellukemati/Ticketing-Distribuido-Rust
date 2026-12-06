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
use crate::dominio::motor_transaccional::MotorTransaccional;
use crate::dominio::operacion_motor::OperacionMotor;
use crate::dominio::preparacion::Preparacion;
use crate::dominio::resultado_reserva::ResultadoReserva;
use crate::dominio::resumen_evento::ResumenEvento;
use crate::dominio::sugerencia::Sugerencia;
use crate::dominio::ticket::Ticket;
use crate::dominio::PedidoId;
use crate::persistencia::{OperacionHuerfana, RegistroWalEvento, TipoOperacionWal};
use std::collections::HashMap;
use std::sync::{Mutex, PoisonError};
use std::time::{SystemTime, UNIX_EPOCH};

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
/// - **Foto coherente (`ingresados <= vendidos`):** `listar_eventos` lee `tickets.ingresados`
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

impl MotorTransaccional for MotorDesacoplado {
    fn preparar(&self, op: OperacionMotor) -> Result<Preparacion, ErrorReserva> {
        let ahora_ms = || {
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map(|d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
                .unwrap_or(0)
        };
        match op {
            OperacionMotor::Reservar {
                evento_id,
                asientos,
                pedido,
                cliente_id,
                monto,
                ahora,
            } => {
                let (ordenados, vence, ya_aplicada) =
                    self.entrada(evento_id)?.0.lock()?.preparar_reserva(
                        pedido,
                        &asientos,
                        cliente_id,
                        monto,
                        ahora,
                        self.ttl_reserva_ms,
                    )?;
                let resultado = ResultadoReserva {
                    pedido,
                    evento_id,
                    asientos: ordenados.clone(),
                    vence,
                };
                let tipo_wal = if ya_aplicada {
                    None
                } else {
                    Some(TipoOperacionWal::ReservaTemporal {
                        cliente_id,
                        monto,
                        asientos: ordenados,
                        expira_ts: vence,
                    })
                };
                Ok(Preparacion {
                    evento_id,
                    pedido,
                    timestamp: ahora,
                    transaccion_id: format!("TX-{evento_id}-P{pedido}"),
                    tipo_wal,
                    resultado_reserva: Some(resultado),
                    tickets: Vec::new(),
                    ingreso_permitido: false,
                    vence_previo: vence,
                })
            }
            OperacionMotor::Confirmar { evento_id, pedido } => {
                let (asientos, vence_previo) = self
                    .entrada(evento_id)?
                    .0
                    .lock()?
                    .preparar_confirmacion(pedido)?;
                let tickets: Vec<Ticket> = asientos
                    .iter()
                    .map(|&asiento| Ticket::emitir(evento_id, asiento, pedido))
                    .collect();
                let ticket_ids = tickets.iter().map(|t| t.ticket_id.clone()).collect();
                Ok(Preparacion {
                    evento_id,
                    pedido,
                    timestamp: ahora_ms(),
                    transaccion_id: format!("TX-{evento_id}-P{pedido}"),
                    tipo_wal: Some(TipoOperacionWal::VentaConfirmada {
                        asientos,
                        ticket_ids,
                    }),
                    resultado_reserva: None,
                    tickets,
                    ingreso_permitido: false,
                    vence_previo,
                })
            }
            OperacionMotor::Liberar { evento_id, pedido } => {
                let preparado = self
                    .entrada(evento_id)?
                    .0
                    .lock()?
                    .preparar_liberacion(pedido)?;
                let (tipo_wal, vence_previo) = match preparado {
                    Some((asientos, vence)) => (
                        Some(TipoOperacionWal::ReservaCancelada {
                            asientos,
                            motivo: String::from("Reserva liberada"),
                        }),
                        vence,
                    ),
                    None => (None, 0),
                };
                Ok(Preparacion {
                    evento_id,
                    pedido,
                    timestamp: ahora_ms(),
                    transaccion_id: format!("TX-{evento_id}-P{pedido}"),
                    tipo_wal,
                    resultado_reserva: None,
                    tickets: Vec::new(),
                    ingreso_permitido: false,
                    vence_previo,
                })
            }
            OperacionMotor::ValidarIngreso {
                evento_id,
                ticket_id,
                molinete_id,
            } => {
                let permitido = self
                    .eventos
                    .get(&evento_id)
                    .is_some_and(|(_, tickets)| tickets.preparar_validacion(&ticket_id));
                let tipo_wal = permitido.then(|| TipoOperacionWal::MolineteIngreso {
                    ticket_id: ticket_id.clone(),
                    molinete_id,
                });
                Ok(Preparacion {
                    evento_id,
                    pedido: 0,
                    timestamp: ahora_ms(),
                    transaccion_id: format!("MOL-{evento_id}-{molinete_id}-{ticket_id}"),
                    tipo_wal,
                    resultado_reserva: None,
                    tickets: Vec::new(),
                    ingreso_permitido: permitido,
                    vence_previo: 0,
                })
            }
        }
    }

    fn completar(&self, prep: &Preparacion) {
        let Some(tipo) = &prep.tipo_wal else {
            return;
        };
        let Some((asientos_lock, tickets)) = self.eventos.get(&prep.evento_id) else {
            return;
        };
        match tipo {
            TipoOperacionWal::ReservaTemporal {
                cliente_id,
                monto,
                asientos,
                expira_ts,
            } => {
                let mut evento = asientos_lock.lock().unwrap_or_else(PoisonError::into_inner);
                evento.completar_reserva(prep.pedido, asientos, *expira_ts, *cliente_id, *monto);
            }
            TipoOperacionWal::VentaConfirmada { asientos, .. } => {
                let mut evento = asientos_lock.lock().unwrap_or_else(PoisonError::into_inner);
                evento.completar_confirmacion(prep.pedido, asientos);
                for &asiento in asientos {
                    tickets.emitir(asiento, prep.pedido);
                }
            }
            TipoOperacionWal::ReservaCancelada { asientos, .. } => {
                let mut evento = asientos_lock.lock().unwrap_or_else(PoisonError::into_inner);
                evento.completar_liberacion(prep.pedido, asientos);
            }
            TipoOperacionWal::MolineteIngreso { ticket_id, .. } => {
                tickets.completar_validacion(ticket_id);
            }
        }
    }

    fn descartar(&self, prep: &Preparacion) {
        let Some(tipo) = &prep.tipo_wal else {
            return;
        };
        let Some((asientos_lock, tickets)) = self.eventos.get(&prep.evento_id) else {
            return;
        };
        match tipo {
            TipoOperacionWal::ReservaTemporal { asientos, .. } => {
                let mut evento = asientos_lock.lock().unwrap_or_else(PoisonError::into_inner);
                evento.descartar_reserva(prep.pedido, asientos);
            }
            TipoOperacionWal::VentaConfirmada { asientos, .. } => {
                let mut evento = asientos_lock.lock().unwrap_or_else(PoisonError::into_inner);
                evento.descartar_confirmacion(prep.pedido, asientos, prep.vence_previo);
            }
            TipoOperacionWal::ReservaCancelada { asientos, .. } => {
                let mut evento = asientos_lock.lock().unwrap_or_else(PoisonError::into_inner);
                evento.descartar_liberacion(prep.pedido, asientos, prep.vence_previo);
            }
            TipoOperacionWal::MolineteIngreso { ticket_id, .. } => {
                tickets.descartar_validacion(ticket_id);
            }
        }
    }

    fn aplicar_comprometido(&self, registro: &RegistroWalEvento) -> Result<(), ErrorReserva> {
        let (asientos_lock, tickets) = self.entrada(registro.evento_id)?;
        match &registro.tipo {
            TipoOperacionWal::ReservaTemporal {
                cliente_id,
                monto,
                asientos,
                expira_ts,
            } => {
                let pedido = registro
                    .pedido_id()
                    .ok_or(ErrorReserva::PedidoInconsistente(0))?;
                let ttl_ms = expira_ts.saturating_sub(registro.timestamp);
                asientos_lock.lock()?.reservar_con_datos(
                    pedido,
                    asientos,
                    *cliente_id,
                    *monto,
                    registro.timestamp,
                    ttl_ms,
                )?;
            }
            TipoOperacionWal::VentaConfirmada { .. } => {
                let pedido = registro
                    .pedido_id()
                    .ok_or(ErrorReserva::PedidoInconsistente(0))?;
                let mut evento = asientos_lock.lock()?;
                let asientos = evento.confirmar(pedido)?;
                for &asiento in &asientos {
                    tickets.emitir(asiento, pedido);
                }
            }
            TipoOperacionWal::ReservaCancelada { .. } => {
                let pedido = registro
                    .pedido_id()
                    .ok_or(ErrorReserva::PedidoInconsistente(0))?;
                asientos_lock.lock()?.liberar(pedido)?;
            }
            TipoOperacionWal::MolineteIngreso { ticket_id, .. } => {
                tickets.completar_validacion(ticket_id);
            }
        }
        Ok(())
    }

    fn reservas_en_vuelo(&self) -> Vec<OperacionHuerfana> {
        let mut resultado = Vec::new();
        for (&evento_id, (asientos_lock, _)) in &self.eventos {
            let evento = asientos_lock.lock().unwrap_or_else(PoisonError::into_inner);
            for (pedido_id, activa) in evento.reservas_activas_snapshot() {
                resultado.push(OperacionHuerfana {
                    evento_id,
                    seq: 0,
                    timestamp: 0,
                    pedido_id,
                    transaccion_id: format!("TX-{evento_id}-P{pedido_id}"),
                    cliente_id: activa.cliente_id,
                    monto: activa.monto,
                    asientos: activa.asientos,
                    expira_ts: activa.vence,
                });
            }
        }
        resultado
    }

    fn reemplazar_evento(&self, estado: EstadoEvento) -> Result<(), ErrorReserva> {
        let (nuevo_evento, tickets_recuperados) = estado.en_partes();
        let evento_id = nuevo_evento.id();
        let (asientos_lock, tickets) = self.entrada(evento_id)?;
        let mut guard = asientos_lock.lock()?;
        *guard = nuevo_evento;
        tickets.reemplazar_desde_tickets(tickets_recuperados.values());
        Ok(())
    }

    fn siguiente_pedido_evento(&self, evento_id: u32) -> Result<PedidoId, ErrorReserva> {
        Ok(self.entrada(evento_id)?.0.lock()?.siguiente_pedido())
    }

    fn actualizar_ultimo_pedido_evento(&self, evento_id: u32, pedido: PedidoId) {
        if let Some((asientos_lock, _)) = self.eventos.get(&evento_id) {
            let mut evento = asientos_lock.lock().unwrap_or_else(PoisonError::into_inner);
            evento.actualizar_ultimo_pedido(pedido);
        }
    }

    fn resumen_evento(&self, evento_id: u32, ahora: u64) -> Result<ResumenEvento, ErrorReserva> {
        let (asientos_lock, tickets) = self.entrada(evento_id)?;
        let ingresados = tickets.ingresados();
        Ok(asientos_lock.lock()?.resumen(ahora, ingresados))
    }
}
