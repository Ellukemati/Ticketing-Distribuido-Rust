//! Registro lock-free de tickets emitidos y validaciones de molinete para un evento.

use crate::dominio::{PedidoId, Ticket};
use std::sync::atomic::{AtomicU64, AtomicU8, AtomicUsize, Ordering};

/// El asiento todavía no tiene ningún ticket emitido.
const ESTADO_NO_EMITIDO: u8 = 0;

/// El ticket fue emitido al confirmar la venta y todavía no se utilizó en un molinete.
const ESTADO_EMITIDO: u8 = 1;

/// El ticket ya fue consumido en un molinete; no puede volver a habilitarse.
const ESTADO_USADO: u8 = 2;

/// El ticket está siendo validado en un molinete mientras su ingreso se persiste/replica.
const ESTADO_VALIDANDO: u8 = 3;

/// Registro de entradas de un único evento, completamente *lock-free* para los molinetes.
///
/// Aprovecha dos propiedades del dominio:
/// - Los asientos del evento están numerados de forma densa de `1..=capacidad`.
/// - Todo ticket tiene formato canónico `EV{evento}-S{asiento}-P{pedido}` y cada asiento pasa a
///   `Vendido` como máximo una vez en la vida del evento.
///
/// Por cada asiento mantiene dos arreglos atómicos paralelos (`estados` y `duenos`), sin
/// `HashMap`, sin locks y sin alocaciones en el camino crítico de validación:
///
/// - **Emisión (`emitir`):** verifica `estado == NO_EMITIDO`, escribe `dueno` con `Relaxed` y
///   publica `ESTADO_EMITIDO` con `Release`. Nunca pisa un ticket ya emitido o usado.
/// - **Consulta (`puede_ingresar`):** parsea el `ticket_id` en forma estrictamente canónica,
///   lee `estado` con `Acquire` (estableciendo *happens-before* con el `Release` de emisión) y
///   compara `dueno` con `Relaxed`.
/// - **Validación (`validar_ingreso`):** tras validar `ESTADO_EMITIDO` (`Acquire`) y `dueno`,
///   ejecuta un único `compare_exchange(ESTADO_EMITIDO, ESTADO_USADO, AcqRel, Acquire)`. Solo el
///   hilo que gana el CAS incrementa `ingresados` (`Relaxed`) y devuelve `true`.
pub struct RegistroTickets {
    evento_id: u32,
    estados: Vec<AtomicU8>,
    duenos: Vec<AtomicU64>,
    ingresados: AtomicUsize,
}

impl RegistroTickets {
    /// Crea un registro vacío para `evento_id` con `capacidad` asientos.
    pub fn nuevo(evento_id: u32, capacidad: usize) -> Self {
        let mut estados = Vec::with_capacity(capacidad);
        let mut duenos = Vec::with_capacity(capacidad);
        for _ in 0..capacidad {
            estados.push(AtomicU8::new(ESTADO_NO_EMITIDO));
            duenos.push(AtomicU64::new(0));
        }
        Self {
            evento_id,
            estados,
            duenos,
            ingresados: AtomicUsize::new(0),
        }
    }

    /// Reconstruye el registro de `evento_id` a partir de tickets recuperados (por ejemplo, del WAL).
    ///
    /// Ignora tickets de otros eventos o fuera de rango. Conserva el estado `usado` de cada ticket
    /// y cuenta `ingresados` sin duplicar ni rehabilitar entradas ya consumidas.
    pub fn desde_tickets<'a>(
        evento_id: u32,
        capacidad: usize,
        tickets: impl IntoIterator<Item = &'a Ticket>,
    ) -> Self {
        let registro = Self::nuevo(evento_id, capacidad);
        for ticket in tickets {
            if ticket.evento_id != evento_id {
                continue;
            }
            registro.restaurar(ticket.asiento_id, ticket.pedido_id, ticket.usado);
        }
        registro
    }

    /// Identificador del evento al que pertenece este registro.
    pub fn evento_id(&self) -> u32 {
        self.evento_id
    }

    /// Cantidad de asientos que soporta este registro.
    pub fn capacidad(&self) -> usize {
        self.estados.len()
    }

    /// Cantidad de tickets ya consumidos en molinetes para este evento.
    ///
    /// Se lee sin locks (`Relaxed`). Para mantener `ingresados <= vendidos` al construir una foto
    /// del evento, debe leerse **antes** de leer `vendidos` bajo el lock de asientos.
    pub fn ingresados(&self) -> usize {
        self.ingresados.load(Ordering::Relaxed)
    }

    /// Habilita el ticket `(evento_id, asiento_id, pedido_id)` si el asiento aún no fue emitido.
    ///
    /// Solo transiciona desde `NO_EMITIDO`: una llamada repetida o un replay jamás sobreescriben
    /// un ticket ya emitido ni rehabilitan uno ya usado.
    pub fn emitir(&self, asiento_id: u32, pedido_id: PedidoId) {
        let Some(pos) = self.posicion(asiento_id) else {
            return;
        };
        if self.estados[pos].load(Ordering::Acquire) != ESTADO_NO_EMITIDO {
            return;
        }
        self.duenos[pos].store(pedido_id, Ordering::Relaxed);
        self.estados[pos].store(ESTADO_EMITIDO, Ordering::Release);
    }

    /// Consulta sin consumir si `ticket_id` corresponde a un ticket emitido y sin usar.
    pub fn puede_ingresar(&self, ticket_id: &str) -> bool {
        let Some((pos, pedido)) = self.parsear_ticket(ticket_id) else {
            return false;
        };
        self.estados[pos].load(Ordering::Acquire) == ESTADO_EMITIDO
            && self.duenos[pos].load(Ordering::Relaxed) == pedido
    }

    /// Valida y consume atómicamente `ticket_id`.
    ///
    /// Devuelve `true` exactamente una vez para un ticket emitido y válido de este evento;
    /// cualquier formato no canónico, otro evento, pedido distinto, asiento inexistente o
    /// reintento devuelve `false`.
    pub fn validar_ingreso(&self, ticket_id: &str) -> bool {
        let Some((pos, pedido)) = self.parsear_ticket(ticket_id) else {
            return false;
        };
        if self.estados[pos].load(Ordering::Acquire) != ESTADO_EMITIDO {
            return false;
        }
        if self.duenos[pos].load(Ordering::Relaxed) != pedido {
            return false;
        }
        if self.estados[pos]
            .compare_exchange(
                ESTADO_EMITIDO,
                ESTADO_USADO,
                Ordering::AcqRel,
                Ordering::Acquire,
            )
            .is_ok()
        {
            self.ingresados.fetch_add(1, Ordering::Relaxed);
            true
        } else {
            false
        }
    }

    /// Fase 1: transiciona atómicamente `EMITIDO` → `VALIDANDO` sin tomar locks.
    ///
    /// Devuelve `true` solo al hilo que gana el CAS, evitando que otro molinete valide el mismo
    /// ticket mientras se persiste y replica en el WAL.
    pub fn preparar_validacion(&self, ticket_id: &str) -> bool {
        let Some((pos, pedido)) = self.parsear_ticket(ticket_id) else {
            return false;
        };
        if self.estados[pos].load(Ordering::Acquire) != ESTADO_EMITIDO {
            return false;
        }
        if self.duenos[pos].load(Ordering::Relaxed) != pedido {
            return false;
        }
        self.estados[pos]
            .compare_exchange(
                ESTADO_EMITIDO,
                ESTADO_VALIDANDO,
                Ordering::AcqRel,
                Ordering::Acquire,
            )
            .is_ok()
    }

    /// Fase 2 (infalible): promueve `VALIDANDO` (o `EMITIDO` en replay/follower) a `USADO`.
    pub fn completar_validacion(&self, ticket_id: &str) {
        let Some((pos, pedido)) = self.parsear_ticket(ticket_id) else {
            return;
        };
        if self.duenos[pos].load(Ordering::Relaxed) != pedido {
            return;
        }
        if self.estados[pos]
            .compare_exchange(
                ESTADO_VALIDANDO,
                ESTADO_USADO,
                Ordering::AcqRel,
                Ordering::Acquire,
            )
            .is_ok()
            || self.estados[pos]
                .compare_exchange(
                    ESTADO_EMITIDO,
                    ESTADO_USADO,
                    Ordering::AcqRel,
                    Ordering::Acquire,
                )
                .is_ok()
        {
            self.ingresados.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// Reversión de una validación tentativa (`VALIDANDO` → `EMITIDO`) si no llegó a enviarse.
    pub fn descartar_validacion(&self, ticket_id: &str) {
        let Some((pos, pedido)) = self.parsear_ticket(ticket_id) else {
            return;
        };
        if self.duenos[pos].load(Ordering::Relaxed) != pedido {
            return;
        }
        let _ = self.estados[pos].compare_exchange(
            ESTADO_VALIDANDO,
            ESTADO_EMITIDO,
            Ordering::AcqRel,
            Ordering::Acquire,
        );
    }

    /// Reinicia completamente el registro con `tickets` recuperados (usado al truncar/reconstruir
    /// un único evento tras una divergencia en reincorporación).
    pub fn reemplazar_desde_tickets<'a>(&self, tickets: impl IntoIterator<Item = &'a Ticket>) {
        for pos in 0..self.estados.len() {
            self.estados[pos].store(ESTADO_NO_EMITIDO, Ordering::Release);
            self.duenos[pos].store(0, Ordering::Relaxed);
        }
        self.ingresados.store(0, Ordering::Relaxed);
        for ticket in tickets {
            if ticket.evento_id != self.evento_id {
                continue;
            }
            self.restaurar(ticket.asiento_id, ticket.pedido_id, ticket.usado);
        }
    }

    /// Restaura un ticket recuperado con su estado inicial (`EMITIDO` o `USADO`), solo si el slot
    /// todavía está en `NO_EMITIDO`.
    fn restaurar(&self, asiento_id: u32, pedido_id: PedidoId, usado: bool) {
        let Some(pos) = self.posicion(asiento_id) else {
            return;
        };
        if self.estados[pos].load(Ordering::Acquire) != ESTADO_NO_EMITIDO {
            return;
        }
        self.duenos[pos].store(pedido_id, Ordering::Relaxed);
        if usado {
            self.estados[pos].store(ESTADO_USADO, Ordering::Release);
            self.ingresados.fetch_add(1, Ordering::Relaxed);
        } else {
            self.estados[pos].store(ESTADO_EMITIDO, Ordering::Release);
        }
    }

    /// Convierte un `asiento_id` (`1..=capacidad`) a índice de vector (`0..capacidad`).
    fn posicion(&self, asiento_id: u32) -> Option<usize> {
        let indice = usize::try_from(asiento_id).ok()?.checked_sub(1)?;
        (indice < self.estados.len()).then_some(indice)
    }

    /// Parsea `ticket_id` exigiendo coincidencia exacta con el formato canónico
    /// `EV{evento_id}-S{asiento_id}-P{pedido_id}` (sin signos ni ceros a la izquierda).
    fn parsear_ticket(&self, ticket_id: &str) -> Option<(usize, PedidoId)> {
        let resto = ticket_id.strip_prefix("EV")?;
        let (evento_texto, resto) = resto.split_once("-S")?;
        let (asiento_texto, pedido_texto) = resto.split_once("-P")?;

        let evento = parsear_u32_canonico(evento_texto)?;
        if evento != self.evento_id {
            return None;
        }
        let asiento = parsear_u32_canonico(asiento_texto)?;
        let pos = self.posicion(asiento)?;
        let pedido = parsear_u64_canonico(pedido_texto)?;
        Some((pos, pedido))
    }
}

/// Parsea un `u32` en base 10 sin signo ni ceros a la izquierda (permite `"0"`).
fn parsear_u32_canonico(texto: &str) -> Option<u32> {
    if !es_entero_canonico(texto) {
        return None;
    }
    texto.parse::<u32>().ok()
}

/// Parsea un `u64` en base 10 sin signo ni ceros a la izquierda (permite `"0"`).
fn parsear_u64_canonico(texto: &str) -> Option<u64> {
    if !es_entero_canonico(texto) {
        return None;
    }
    texto.parse::<u64>().ok()
}

/// Verifica que `texto` sea un entero decimal no negativo en forma canónica (solo dígitos ASCII,
/// sin signo `'+'`/`'-'` y sin ceros a la izquierda salvo el propio `"0"`).
fn es_entero_canonico(texto: &str) -> bool {
    !texto.is_empty()
        && texto.bytes().all(|byte| byte.is_ascii_digit())
        && (texto.len() == 1 || !texto.starts_with('0'))
}
