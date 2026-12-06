//! Contrato transaccional en dos fases (*preparar → completar*) para motores en memoria.

use crate::concurrencia::EstadoEvento;
use crate::dominio::error_reserva::ErrorReserva;
use crate::dominio::motor_reserva::MotorReserva;
use crate::dominio::operacion_motor::OperacionMotor;
use crate::dominio::preparacion::Preparacion;
use crate::dominio::resumen_evento::ResumenEvento;
use crate::dominio::PedidoId;
use crate::persistencia::{OperacionHuerfana, RegistroWalEvento};

/// Extiende [`MotorReserva`] con transiciones en dos fases para desacoplar locks de dominio del I/O.
///
/// # Invariante de conmutatividad
/// Un recurso (asiento, pedido o ticket) con una operación preparada en estado tentativo no puede
/// ser tocado por ninguna otra operación hasta que se complete o descarte. Dos operaciones
/// preparadas simultáneamente sobre el mismo evento jamás comparten recursos y por lo tanto
/// **conmutan** en el WAL, permitiendo asignar `seq`, ejecutar `fsync` por lotes y replicar sin
/// retener ningún lock del evento durante I/O.
pub trait MotorTransaccional: MotorReserva + Send + Sync {
    /// Valida la operación y marca sus recursos como pendientes bajo un lock corto de memoria.
    fn preparar(&self, op: OperacionMotor) -> Result<Preparacion, ErrorReserva>;

    /// Aplica la transición final comprometida de forma **infalible** bajo un lock corto.
    fn completar(&self, prep: &Preparacion);

    /// Revierte los recursos tentativos de `prep` (usado solo ante fallos previos al envío o reconstrucción).
    fn descartar(&self, prep: &Preparacion);

    /// Aplica directamente en RAM un registro ya comprometido (usado en replay y en followers
    /// cuando `seq <= commit_seq`).
    fn aplicar_comprometido(&self, registro: &RegistroWalEvento) -> Result<(), ErrorReserva>;

    /// Devuelve una instantánea de todas las reservas temporales activas comprometidas en memoria.
    fn reservas_en_vuelo(&self) -> Vec<OperacionHuerfana>;

    /// Reemplaza el estado en RAM de un único evento (usado al truncar y reconstruir tras una
    /// divergencia en reincorporación).
    fn reemplazar_evento(&self, estado: EstadoEvento) -> Result<(), ErrorReserva>;

    /// Asigna el siguiente [`PedidoId`] monotónico local a `evento_id`.
    fn siguiente_pedido_evento(&self, evento_id: u32) -> Result<PedidoId, ErrorReserva>;

    /// Avanza el contador de pedidos de `evento_id` si `pedido` es mayor al actual.
    fn actualizar_ultimo_pedido_evento(&self, evento_id: u32, pedido: PedidoId);

    /// Devuelve el resumen de un único evento en el instante `ahora`.
    fn resumen_evento(&self, evento_id: u32, ahora: u64) -> Result<ResumenEvento, ErrorReserva>;
}
