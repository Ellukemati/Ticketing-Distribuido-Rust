//! Decorador de [`MotorReserva`] que agrega persistencia Write-Ahead Log (Sharded WAL).

use crate::dominio::{
    ErrorReserva, MotorReserva, PedidoId, ResultadoReserva, ResumenEvento, Sugerencia, Ticket,
};
use crate::persistencia::gestor_wal::GestorWal;
use crate::persistencia::replicador_wal::ReplicadorWal;
use crate::persistencia::tipo_operacion_wal::TipoOperacionWal;
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

/// Envuelve cualquier [`MotorReserva`] para persistir cada mutación en el Sharded WAL.
///
/// Permite enchufar persistencia atómica sobre [`MotorMutex`](crate::concurrencia::MotorMutex)
/// o [`MotorMpsc`](crate::concurrencia::MotorMpsc) sin modificar ninguna implementación existente.
/// Opcionalmente admite un [`ReplicadorWal`] para replicación semi-sincrónica hacia Followers.
///
/// # Orden Write-Ahead y Seguridad de Locks
/// - `reservar_asientos`: valida y reserva en el motor interno, persiste `ReservaTemporal` en
///   disco (con `sync_data`) y (si hay replicador) espera el ACK de réplica **antes** de devolver
///   `Ok` al orquestador de compra. Si el disco o la replicación fallan, revierte la reserva.
/// - `confirmar_reserva`: confirma en memoria, persiste `VentaConfirmada` en disco y replica
///   antes de entregar los tickets al llamador.
/// - `liberar_reserva` y `validar_ingreso`: persisten y replican `ReservaCancelada` y
///   `MolineteIngreso`.
/// - Nunca se mantiene el lock interno de `asientos_por_pedido` durante llamadas al motor, WAL
///   ni replicador.
pub struct MotorConWal {
    motor: Arc<dyn MotorReserva>,
    wal: Arc<GestorWal>,
    replicador: Option<Arc<dyn ReplicadorWal>>,
    asientos_por_pedido: Mutex<HashMap<(u32, PedidoId), Vec<u32>>>,
}

impl MotorConWal {
    /// Construye un motor persistente local combinando un motor en memoria y un [`GestorWal`].
    pub fn nuevo(motor: Arc<dyn MotorReserva>, wal: Arc<GestorWal>) -> Self {
        Self {
            motor,
            wal,
            replicador: None,
            asientos_por_pedido: Mutex::new(HashMap::new()),
        }
    }

    /// Construye un motor persistente con replicación semi-sincrónica hacia las réplicas.
    pub fn con_replicador(
        motor: Arc<dyn MotorReserva>,
        wal: Arc<GestorWal>,
        replicador: Arc<dyn ReplicadorWal>,
    ) -> Self {
        Self {
            motor,
            wal,
            replicador: Some(replicador),
            asientos_por_pedido: Mutex::new(HashMap::new()),
        }
    }

    /// Devuelve una referencia al [`GestorWal`] subyacente.
    pub fn wal(&self) -> &Arc<GestorWal> {
        &self.wal
    }

    /// Persiste en el WAL local y, si hay replicador configurado, replica antes de confirmar.
    fn persistir_y_replicar(
        &self,
        evento_id: u32,
        timestamp: u64,
        transaccion_id: String,
        tipo: TipoOperacionWal,
    ) -> Result<(), ()> {
        let registro = self
            .wal
            .registrar(evento_id, timestamp, transaccion_id, tipo)
            .map_err(|_| ())?;
        if let Some(replicador) = &self.replicador {
            replicador.replicar(&registro).map_err(|_| ())?;
        }
        Ok(())
    }

    /// Convención compartida de `transaccion_id` (`TX-{evento}-P{pedido}`).
    fn transaccion_id(evento_id: u32, pedido: PedidoId) -> String {
        format!("TX-{evento_id}-P{pedido}")
    }

    /// Timestamp Unix actual en milisegundos para operaciones que no reciben `ahora`.
    fn ahora_unix_ms() -> u64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
            .unwrap_or(0)
    }
}

impl MotorReserva for MotorConWal {
    /// Solo lee: delega en el motor interno y no registra nada en el WAL.
    fn listar_eventos(&self, ahora: u64) -> Result<Vec<ResumenEvento>, ErrorReserva> {
        self.motor.listar_eventos(ahora)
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
        let resultado = self
            .motor
            .reservar_asientos(evento_id, asientos, pedido, ahora)?;

        let tipo = TipoOperacionWal::ReservaTemporal {
            cliente_id: 0,
            asientos: resultado.asientos.clone(),
            expira_ts: resultado.vence,
        };

        if self
            .persistir_y_replicar(
                evento_id,
                ahora,
                Self::transaccion_id(evento_id, pedido),
                tipo,
            )
            .is_err()
        {
            let _ = self.motor.liberar_reserva(evento_id, pedido);
            return Err(ErrorReserva::PedidoInconsistente(pedido));
        }

        if let Ok(mut mapa) = self.asientos_por_pedido.lock() {
            mapa.insert((evento_id, pedido), resultado.asientos.clone());
        }

        Ok(resultado)
    }

    fn confirmar_reserva(
        &self,
        evento_id: u32,
        pedido: PedidoId,
    ) -> Result<Vec<Ticket>, ErrorReserva> {
        let tickets = self.motor.confirmar_reserva(evento_id, pedido)?;
        let asientos: Vec<u32> = tickets.iter().map(|t| t.asiento_id).collect();
        let ticket_ids: Vec<String> = tickets.iter().map(|t| t.ticket_id.clone()).collect();

        let tipo = TipoOperacionWal::VentaConfirmada {
            asientos,
            ticket_ids,
        };

        if self
            .persistir_y_replicar(
                evento_id,
                Self::ahora_unix_ms(),
                Self::transaccion_id(evento_id, pedido),
                tipo,
            )
            .is_err()
        {
            return Err(ErrorReserva::PedidoInconsistente(pedido));
        }

        if let Ok(mut mapa) = self.asientos_por_pedido.lock() {
            mapa.remove(&(evento_id, pedido));
        }

        Ok(tickets)
    }

    fn liberar_reserva(&self, evento_id: u32, pedido: PedidoId) -> Result<(), ErrorReserva> {
        self.motor.liberar_reserva(evento_id, pedido)?;
        let asientos = self
            .asientos_por_pedido
            .lock()
            .ok()
            .and_then(|mut mapa| mapa.remove(&(evento_id, pedido)))
            .unwrap_or_default();

        let tipo = TipoOperacionWal::ReservaCancelada {
            asientos,
            motivo: String::from("Reserva liberada"),
        };

        if self
            .persistir_y_replicar(
                evento_id,
                Self::ahora_unix_ms(),
                Self::transaccion_id(evento_id, pedido),
                tipo,
            )
            .is_err()
        {
            return Err(ErrorReserva::PedidoInconsistente(pedido));
        }

        Ok(())
    }

    fn validar_ingreso(
        &self,
        evento_id: u32,
        ticket_id: &str,
        molinete_id: u32,
    ) -> Result<bool, ErrorReserva> {
        let permitido = self
            .motor
            .validar_ingreso(evento_id, ticket_id, molinete_id)?;
        if permitido {
            let tipo = TipoOperacionWal::MolineteIngreso {
                ticket_id: ticket_id.to_owned(),
                molinete_id,
            };
            let tx_id = format!("MOL-{evento_id}-{molinete_id}-{ticket_id}");
            if self
                .persistir_y_replicar(evento_id, Self::ahora_unix_ms(), tx_id, tipo)
                .is_err()
            {
                return Err(ErrorReserva::CanalCerrado);
            }
        }
        Ok(permitido)
    }
}
