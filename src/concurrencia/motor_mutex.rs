//! Motor de reservas con memoria compartida: un `Mutex` por evento.
//!
//! Diseño en `docs/diseno/05_diseno_variantes_concurrencia.md`, sección 4.1.

use crate::concurrencia::estado_evento::EstadoEvento;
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

/// Motor de reservas donde cada evento está protegido por su propio [`Mutex`].
///
/// El catálogo de eventos se fija al construirlo, así que se consulta sin lock. Eventos
/// distintos no comparten ningún lock, y operaciones sobre un mismo evento se serializan.
///
/// **Sin deadlock:** cada operación toma exactamente un lock (el de su evento) y lo suelta
/// antes de devolver; nunca se pide un segundo lock con uno tomado, por lo que no hay
/// "mantener y esperar" ni espera circular.
pub struct MotorMutex {
    eventos: HashMap<u32, Mutex<EstadoEvento>>,
    ttl_reserva_ms: u64,
}

impl MotorMutex {
    /// Crea un motor con `eventos`, todos sin asientos vendidos ni tickets emitidos.
    ///
    /// Si dos eventos tienen el mismo id, queda el último.
    pub fn nuevo(eventos: Vec<Evento>) -> Self {
        Self::desde_estados(eventos.into_iter().map(EstadoEvento::nuevo).collect())
    }

    /// Crea un motor con `estados` ya construidos, por ejemplo recuperados de un WAL.
    ///
    /// Conservan sus asientos reservados y vendidos, sus tickets emitidos y cuáles de ellos
    /// ya se usaron en un molinete. Si dos estados tienen el mismo id, queda el último.
    pub fn desde_estados(estados: Vec<EstadoEvento>) -> Self {
        let eventos = estados
            .into_iter()
            .map(|estado| (estado.evento().id(), Mutex::new(estado)))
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

    /// Estado protegido del evento, o `EventoInexistente` si no está en el catálogo.
    fn estado(&self, evento_id: u32) -> Result<&Mutex<EstadoEvento>, ErrorReserva> {
        self.eventos
            .get(&evento_id)
            .ok_or(ErrorReserva::EventoInexistente(evento_id))
    }
}

impl MotorReserva for MotorMutex {
    /// Recorre el catálogo tomando el lock de un evento por vez y soltándolo antes de pasar
    /// al siguiente, así que mantiene la regla de un solo lock por operación.
    ///
    /// Mientras se resume un evento sus ventas esperan: el recorrido es proporcional solo a las
    /// reservas temporales activas del evento, no a la cantidad de asientos ni de ventas confirmadas.
    fn listar_eventos(&self, ahora: u64) -> Result<Vec<ResumenEvento>, ErrorReserva> {
        let mut resumenes = Vec::with_capacity(self.eventos.len());
        for estado in self.eventos.values() {
            resumenes.push(estado.lock()?.resumen(ahora));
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
        self.estado(evento_id)?.lock()?.sugerir(cantidad, ahora)
    }

    fn reservar_asientos(
        &self,
        evento_id: u32,
        asientos: &[u32],
        pedido: PedidoId,
        ahora: u64,
    ) -> Result<ResultadoReserva, ErrorReserva> {
        self.estado(evento_id)?
            .lock()?
            .reservar(pedido, asientos, ahora, self.ttl_reserva_ms)
    }

    fn confirmar_reserva(
        &self,
        evento_id: u32,
        pedido: PedidoId,
    ) -> Result<Vec<Ticket>, ErrorReserva> {
        self.estado(evento_id)?.lock()?.confirmar(pedido)
    }

    fn liberar_reserva(&self, evento_id: u32, pedido: PedidoId) -> Result<(), ErrorReserva> {
        self.estado(evento_id)?.lock()?.liberar(pedido)
    }

    /// Consulta sin consumir si el ticket existe y está libre en `evento_id`.
    fn puede_ingresar(&self, evento_id: u32, ticket_id: &str) -> Result<bool, ErrorReserva> {
        match self.eventos.get(&evento_id) {
            Some(estado) => Ok(estado.lock()?.puede_ingresar(ticket_id)),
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
        match self.eventos.get(&evento_id) {
            Some(estado) => Ok(estado.lock()?.validar_ingreso(ticket_id)),
            None => Ok(false),
        }
    }
}

impl MotorTransaccional for MotorMutex {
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
                let (ordenados, vence, ya_aplicada) = self
                    .estado(evento_id)?
                    .lock()?
                    .evento_mut()
                    .preparar_reserva(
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
                    .estado(evento_id)?
                    .lock()?
                    .evento_mut()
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
                    .estado(evento_id)?
                    .lock()?
                    .evento_mut()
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
                let permitido = match self.eventos.get(&evento_id) {
                    Some(estado) => estado.lock()?.puede_ingresar(&ticket_id),
                    None => false,
                };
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
        let Some(lock) = self.eventos.get(&prep.evento_id) else {
            return;
        };
        let mut estado = lock.lock().unwrap_or_else(PoisonError::into_inner);
        match tipo {
            TipoOperacionWal::ReservaTemporal {
                cliente_id,
                monto,
                asientos,
                expira_ts,
            } => {
                estado.evento_mut().completar_reserva(
                    prep.pedido,
                    asientos,
                    *expira_ts,
                    *cliente_id,
                    *monto,
                );
            }
            TipoOperacionWal::VentaConfirmada { asientos, .. } => {
                estado
                    .evento_mut()
                    .completar_confirmacion(prep.pedido, asientos);
                estado.registrar_tickets_confirmados(prep.pedido, asientos);
            }
            TipoOperacionWal::ReservaCancelada { asientos, .. } => {
                estado
                    .evento_mut()
                    .completar_liberacion(prep.pedido, asientos);
            }
            TipoOperacionWal::MolineteIngreso { ticket_id, .. } => {
                let _ = estado.validar_ingreso(ticket_id);
            }
        }
    }

    fn descartar(&self, prep: &Preparacion) {
        let Some(tipo) = &prep.tipo_wal else {
            return;
        };
        let Some(lock) = self.eventos.get(&prep.evento_id) else {
            return;
        };
        let mut estado = lock.lock().unwrap_or_else(PoisonError::into_inner);
        match tipo {
            TipoOperacionWal::ReservaTemporal { asientos, .. } => {
                estado.evento_mut().descartar_reserva(prep.pedido, asientos);
            }
            TipoOperacionWal::VentaConfirmada { asientos, .. } => {
                estado.evento_mut().descartar_confirmacion(
                    prep.pedido,
                    asientos,
                    prep.vence_previo,
                );
            }
            TipoOperacionWal::ReservaCancelada { asientos, .. } => {
                estado
                    .evento_mut()
                    .descartar_liberacion(prep.pedido, asientos, prep.vence_previo);
            }
            TipoOperacionWal::MolineteIngreso { .. } => {}
        }
    }

    fn aplicar_comprometido(&self, registro: &RegistroWalEvento) -> Result<(), ErrorReserva> {
        let lock = self.estado(registro.evento_id)?;
        let mut estado = lock.lock()?;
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
                estado.reservar_con_datos(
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
                let _ = estado.confirmar(pedido)?;
            }
            TipoOperacionWal::ReservaCancelada { .. } => {
                let pedido = registro
                    .pedido_id()
                    .ok_or(ErrorReserva::PedidoInconsistente(0))?;
                estado.liberar(pedido)?;
            }
            TipoOperacionWal::MolineteIngreso { ticket_id, .. } => {
                let _ = estado.validar_ingreso(ticket_id);
            }
        }
        Ok(())
    }

    fn reservas_en_vuelo(&self) -> Vec<OperacionHuerfana> {
        let mut resultado = Vec::new();
        for (&evento_id, lock) in &self.eventos {
            let estado = lock.lock().unwrap_or_else(PoisonError::into_inner);
            for (pedido_id, activa) in estado.evento().reservas_activas_snapshot() {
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
        let evento_id = estado.evento().id();
        let lock = self.estado(evento_id)?;
        let mut guard = lock.lock()?;
        *guard = estado;
        Ok(())
    }

    fn siguiente_pedido_evento(&self, evento_id: u32) -> Result<PedidoId, ErrorReserva> {
        Ok(self
            .estado(evento_id)?
            .lock()?
            .evento_mut()
            .siguiente_pedido())
    }

    fn actualizar_ultimo_pedido_evento(&self, evento_id: u32, pedido: PedidoId) {
        if let Some(lock) = self.eventos.get(&evento_id) {
            let mut estado = lock.lock().unwrap_or_else(PoisonError::into_inner);
            estado.evento_mut().actualizar_ultimo_pedido(pedido);
        }
    }

    fn resumen_evento(&self, evento_id: u32, ahora: u64) -> Result<ResumenEvento, ErrorReserva> {
        Ok(self.estado(evento_id)?.lock()?.resumen(ahora))
    }
}
