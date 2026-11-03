//! Módulos de concurrencia y sincronización interna.
//!
//! - [`EstadoEvento`]: el evento y sus tickets, sin sincronización. Lo envuelven todas las variantes.
//! - [`MotorMutex`]: memoria compartida, un `Mutex` por evento.
//!
//! Pendiente: `motor_mpsc.rs` (hilo dueño por evento con canales `mpsc`). El diseño completo
//! está en `docs/09_diseno_variantes_concurrencia.md`.

pub mod estado_evento;
pub mod motor_mutex;

pub use estado_evento::EstadoEvento;
pub use motor_mutex::MotorMutex;
