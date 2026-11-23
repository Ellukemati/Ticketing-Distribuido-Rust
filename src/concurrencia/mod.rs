//! Módulos de concurrencia y sincronización interna.
//!
//! - [`EstadoEvento`]: el evento y sus tickets, sin sincronización. Lo envuelven todas las variantes.
//! - [`MotorMutex`]: memoria compartida, un `Mutex` por evento.
//! - [`MotorMpsc`]: paso de mensajes, un hilo dueño por evento y canales `mpsc`.
//! - [`ComandoEvento`]: los mensajes que recibe cada hilo dueño de [`MotorMpsc`].
//!
//! El diseño completo está en `docs/diseno/05_diseno_variantes_concurrencia.md`.

pub mod comando_evento;
pub mod estado_evento;
pub mod motor_mpsc;
pub mod motor_mutex;

pub use comando_evento::ComandoEvento;
pub use estado_evento::EstadoEvento;
pub use motor_mpsc::MotorMpsc;
pub use motor_mutex::MotorMutex;
