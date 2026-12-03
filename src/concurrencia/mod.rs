//! Módulos de concurrencia y sincronización interna.
//!
//! - [`EstadoEvento`]: el evento y sus tickets, sin sincronización. Lo envuelven todas las variantes.
//! - [`MotorMutex`]: memoria compartida, un `Mutex` por evento.
//! - [`MotorDesacoplado`]: asientos con `Mutex<Evento>` y molinetes *lock-free* en [`RegistroTickets`].
//! - [`MotorMpsc`]: paso de mensajes, un hilo dueño por evento y canales `mpsc`.
//! - [`ComandoEvento`]: los mensajes que recibe cada hilo dueño de [`MotorMpsc`].
//! - [`CacheAnalytics`] y [`FotoEventos`]: caché de foto perezosa para lecturas de analytics y cartelera.
//! - [`RegistroTickets`]: registro *lock-free* de entradas emitidas y validación en molinetes.
//!
//! El diseño completo está en `docs/diseno/05_diseno_variantes_concurrencia.md`.

pub mod cache_analytics;
pub mod comando_evento;
pub mod estado_evento;
pub mod foto_eventos;
pub mod motor_desacoplado;
pub mod motor_mpsc;
pub mod motor_mutex;
pub mod registro_tickets;

pub use cache_analytics::CacheAnalytics;
pub use comando_evento::ComandoEvento;
pub use estado_evento::EstadoEvento;
pub use foto_eventos::FotoEventos;
pub use motor_desacoplado::MotorDesacoplado;
pub use motor_mpsc::MotorMpsc;
pub use motor_mutex::MotorMutex;
pub use registro_tickets::RegistroTickets;
