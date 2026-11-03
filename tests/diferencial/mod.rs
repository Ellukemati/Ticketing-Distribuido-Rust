//! Herramientas del test diferencial: una secuencia pseudoaleatoria de operaciones que se
//! aplica a la referencia (`EstadoEvento` en un solo hilo) y a cada motor, para comparar
//! todas las respuestas.

pub mod generador;
pub mod operacion;
pub mod referencia;
pub mod respuesta;

pub use generador::{Generador, ASIENTOS, EVENTOS};
pub use operacion::Operacion;
pub use referencia::Referencia;
pub use respuesta::Respuesta;
