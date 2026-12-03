//! Caché de foto perezosa para desacoplar consultas de analytics y cartelera del motor de reservas.

use crate::concurrencia::foto_eventos::FotoEventos;
use crate::dominio::error_reserva::ErrorReserva;
use crate::dominio::motor_reserva::MotorReserva;
use crate::dominio::resultado_reserva::ResultadoReserva;
use crate::dominio::resumen_evento::ResumenEvento;
use crate::dominio::sugerencia::Sugerencia;
use crate::dominio::ticket::Ticket;
use crate::dominio::PedidoId;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, PoisonError, RwLock};
use std::time::Duration;

/// Caché de lecturas de cartelera y analytics por encima de cualquier [`MotorReserva`].
///
/// Evita que miles de lectores concurrentes de analytics o cartelera disputen los locks del motor
/// de reservas con las ventas y los molinetes:
///
/// - **Primera foto síncrona:** al crearse con `ttl > 0`, toma una foto inicial del motor para que
///   la caché nunca arranque vacía.
/// - **Sin hilos extra (refresco perezoso de turno único):** los lectores dentro del `ttl` solo
///   toman `read()` sobre la foto, clonan el [`Arc`] y sueltan el lock antes de serializar. Al
///   vencer el `ttl`, un único lector gana el turno con `compare_exchange` sobre `refrescando` y
///   consulta el motor; los demás lectores concurrentes reciben de inmediato la foto anterior sin
///   esperar.
/// - **Cero lectura del reloj del sistema para vencimientos:** el `ahora` (ms Unix) sigue entrando
///   como parámetro en cada llamada, preservando el determinismo del motor.
/// - **Modo directo (`ttl == 0`):** desactiva la caché y delega cada consulta al motor, útil para
///   pruebas unitarias de lectura inmediata o cuando se configura `--cache-analytics-ms 0`.
pub struct CacheAnalytics {
    motor: Arc<dyn MotorReserva>,
    ttl: Duration,
    foto: RwLock<Option<FotoEventos>>,
    refrescando: AtomicBool,
}

impl CacheAnalytics {
    /// Crea una caché sobre `motor` con vigencia `ttl`, capturando una primera foto síncrona
    /// en `ahora_inicial` si `ttl` es mayor que cero.
    pub fn nuevo(motor: Arc<dyn MotorReserva>, ttl: Duration, ahora_inicial: u64) -> Self {
        let inicial = if ttl.is_zero() {
            None
        } else {
            motor
                .listar_eventos(ahora_inicial)
                .ok()
                .map(FotoEventos::nueva)
        };
        Self {
            motor,
            ttl,
            foto: RwLock::new(inicial),
            refrescando: AtomicBool::new(false),
        }
    }

    /// Vigencia configurada para reutilizar una misma foto.
    pub fn ttl(&self) -> Duration {
        self.ttl
    }

    /// Indica si la caché está activa (`ttl > 0`).
    pub fn esta_activa(&self) -> bool {
        !self.ttl.is_zero()
    }

    /// Devuelve la última [`FotoEventos`] vigente o la refresca si venció el `ttl`.
    ///
    /// Si otro lector ya está refrescando la foto, devuelve inmediatamente la versión anterior sin
    /// bloquearse. El `RwLock` de la foto se libera antes de devolver para no retenerlo mientras
    /// quien llama serializa o formatea la respuesta.
    pub fn obtener(&self, ahora: u64) -> Result<FotoEventos, ErrorReserva> {
        if self.ttl.is_zero() {
            let resumenes = self.motor.listar_eventos(ahora)?;
            return Ok(FotoEventos::nueva(resumenes));
        }

        let foto_actual = self.leer_foto();
        if let Some(foto) = foto_actual {
            if foto.tomada_en.elapsed() < self.ttl {
                return Ok(foto);
            }
            if self
                .refrescando
                .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
                .is_err()
            {
                return Ok(foto);
            }
            return self.refrescar_con_turno(ahora);
        }

        // Caso excepcional: la foto inicial falló al arrancar (por ejemplo, motor en error).
        let resumenes = self.motor.listar_eventos(ahora)?;
        let nueva = FotoEventos::nueva(resumenes);
        *self.foto.write().unwrap_or_else(PoisonError::into_inner) = Some(nueva.clone());
        Ok(nueva)
    }

    /// Lee y clona el puntero `Arc` de la foto actual soltando el `RwLock` de inmediato.
    fn leer_foto(&self) -> Option<FotoEventos> {
        self.foto
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// Ejecuta el refresco habiendo ganado `refrescando = true` y libera el turno en todos los
    /// caminos (éxito, error o pánico).
    fn refrescar_con_turno(&self, ahora: u64) -> Result<FotoEventos, ErrorReserva> {
        // Doble chequeo: otro lector pudo haber terminado de refrescar justo antes de nuestro CAS.
        if let Some(foto) = self.leer_foto() {
            if foto.tomada_en.elapsed() < self.ttl {
                self.refrescando.store(false, Ordering::Release);
                return Ok(foto);
            }
        }

        let resultado = catch_unwind(AssertUnwindSafe(|| self.motor.listar_eventos(ahora)));
        let resumenes = match resultado {
            Ok(Ok(resumenes)) => resumenes,
            Ok(Err(error)) => {
                self.refrescando.store(false, Ordering::Release);
                return Err(error);
            }
            Err(causa) => {
                self.refrescando.store(false, Ordering::Release);
                std::panic::resume_unwind(causa);
            }
        };

        let nueva = FotoEventos::nueva(resumenes);
        *self.foto.write().unwrap_or_else(PoisonError::into_inner) = Some(nueva.clone());
        self.refrescando.store(false, Ordering::Release);
        Ok(nueva)
    }
}

impl MotorReserva for CacheAnalytics {
    fn listar_eventos(&self, ahora: u64) -> Result<Vec<ResumenEvento>, ErrorReserva> {
        Ok((*self.obtener(ahora)?.resumenes).clone())
    }

    fn sugerir_asientos(
        &self,
        evento_id: u32,
        cantidad: usize,
        ahora: u64,
    ) -> Result<Sugerencia, ErrorReserva> {
        self.motor.sugerir_asientos(evento_id, cantidad, ahora)
    }

    fn reservar_asientos(
        &self,
        evento_id: u32,
        asientos: &[u32],
        pedido: PedidoId,
        ahora: u64,
    ) -> Result<ResultadoReserva, ErrorReserva> {
        self.motor
            .reservar_asientos(evento_id, asientos, pedido, ahora)
    }

    fn reservar_asientos_de_cliente(
        &self,
        evento_id: u32,
        asientos: &[u32],
        pedido: PedidoId,
        cliente_id: u32,
        monto: u64,
        ahora: u64,
    ) -> Result<ResultadoReserva, ErrorReserva> {
        self.motor
            .reservar_asientos_de_cliente(evento_id, asientos, pedido, cliente_id, monto, ahora)
    }

    fn confirmar_reserva(
        &self,
        evento_id: u32,
        pedido: PedidoId,
    ) -> Result<Vec<Ticket>, ErrorReserva> {
        self.motor.confirmar_reserva(evento_id, pedido)
    }

    fn liberar_reserva(&self, evento_id: u32, pedido: PedidoId) -> Result<(), ErrorReserva> {
        self.motor.liberar_reserva(evento_id, pedido)
    }

    fn puede_ingresar(&self, evento_id: u32, ticket_id: &str) -> Result<bool, ErrorReserva> {
        self.motor.puede_ingresar(evento_id, ticket_id)
    }

    fn validar_ingreso(
        &self,
        evento_id: u32,
        ticket_id: &str,
        molinete_id: u32,
    ) -> Result<bool, ErrorReserva> {
        self.motor
            .validar_ingreso(evento_id, ticket_id, molinete_id)
    }
}
