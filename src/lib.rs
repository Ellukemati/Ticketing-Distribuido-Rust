//! Biblioteca principal del Trabajo Práctico de Programación Concurrente (FIUBA 2026 2C).
//!
//! Desarrollado por el equipo **BestEffort**.
//!
//! # Estructura de Módulos
//! - [`constantes`]: Valores fijos, puertos y configuraciones predeterminadas del sistema.
//! - [`benchmark`]: Framework de benchmarking modular e independiente para evaluación de métricas.
//! - [`protocolo`]: Definición de contratos y mensajes para serialización NDJSON y Protobuf.
//! - [`mocks`]: Servidores de simulación para APIs externas (Pagos y Notificaciones por Mail).
//! - [`dominio`]: Lógica de negocio (Eventos, Asientos, Tickets) y trait agnóstico [`dominio::MotorReserva`].
//! - [`concurrencia`]: Implementaciones concurrentes de sincronización interna.
//! - [`compra`]: Orquestación de la compra (reserva, cobro y confirmación o liberación).
//! - [`red`]: Adaptadores entre solicitudes NDJSON y el motor de reservas.
//! - [`cluster`]: Estado y roles para la coordinación líder-seguidor entre nodos.
//! - [`persistencia`]: Motor Sharded WAL, recuperación tras caídas y procesos batch impositivos.

#![deny(missing_docs)]
#![deny(unsafe_code)]

pub mod benchmark;
pub mod cluster;
pub mod compra;
pub mod concurrencia;
pub mod constantes;
pub mod dominio;
pub mod mocks;
pub mod persistencia;
pub mod protocolo;
pub mod red;
