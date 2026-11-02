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

#![deny(missing_docs)]
#![deny(unsafe_code)]

pub mod benchmark;
pub mod concurrencia;
pub mod constantes;
pub mod dominio;
pub mod mocks;
pub mod protocolo;
