//! Decorador de [`MotorReserva`] que agrega persistencia Write-Ahead Log (Sharded WAL).

use crate::dominio::{
    ErrorReserva, MotorReserva, PedidoId, ResultadoReserva, ResumenEvento, Sugerencia, Ticket,
};
use crate::persistencia::gestor_wal::GestorWal;
use crate::persistencia::operacion_huerfana::OperacionHuerfana;
use crate::persistencia::registro_wal_evento::RegistroWalEvento;
use crate::persistencia::replicador_wal::ReplicadorWal;
use crate::persistencia::tipo_operacion_wal::TipoOperacionWal;
use std::collections::HashMap;
use std::sync::{Arc, Mutex, RwLock};
use std::time::{SystemTime, UNIX_EPOCH};

type ReservasEvento = HashMap<PedidoId, Vec<u32>>;

/// Envuelve cualquier [`MotorReserva`] para persistir cada mutación en el Sharded WAL.
///
/// Permite enchufar persistencia atómica sobre [`MotorMutex`](crate::concurrencia::MotorMutex)
/// o [`MotorMpsc`](crate::concurrencia::MotorMpsc) sin modificar ninguna implementación existente.
/// Opcionalmente admite un [`ReplicadorWal`] para replicación semi-sincrónica hacia Followers.
///
/// # Consistencia de Orden, Write-Ahead y Aislamiento por Evento
/// - **Un único `Mutex` por evento (`eventos`):** Cada `evento_id` posee su propio
///   `Arc<Mutex<HashMap<PedidoId, Vec<u32>>>>`, sin ningún lock global compartido entre eventos.
///   Ese lock serializa el par `(mutación en memoria, append en WAL/réplica)` garantizando que el
///   orden del WAL coincida siempre con el orden real en RAM, mientras eventos distintos avanzan
///   en paralelo y `sugerir_asientos` no toma el lock de escritura.
/// - **Verdadero Write-Ahead en `confirmar_reserva` y `liberar_reserva`:** Como el índice de
///   reservas activas vive bajo el lock del evento (incluyendo desalojos y reservas sembradas con
///   [`registrar_reservas_recuperadas`](Self::registrar_reservas_recuperadas)), ambos métodos
///   **escriben y replican al WAL ANTES de mutar RAM**. Si falla el disco o el quórum, la RAM
///   permanece intacta en `Reservado`.
/// - **Ausencia de deadlocks:** El `RwLock` del mapa `eventos` se suelta antes de adquirir el
///   `Mutex` del evento; nunca se toman dos eventos a la vez.
pub struct MotorConWal {
    motor: Arc<dyn MotorReserva>,
    wal: Arc<GestorWal>,
    replicador: Option<Arc<dyn ReplicadorWal>>,
    eventos: RwLock<HashMap<u32, Arc<Mutex<ReservasEvento>>>>,
}

impl MotorConWal {
    /// Construye un motor persistente local combinando un motor en memoria y un [`GestorWal`].
    pub fn nuevo(motor: Arc<dyn MotorReserva>, wal: Arc<GestorWal>) -> Self {
        Self {
            motor,
            wal,
            replicador: None,
            eventos: RwLock::new(HashMap::new()),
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
            eventos: RwLock::new(HashMap::new()),
        }
    }

    /// Siembra las reservas en vuelo recuperadas del WAL para mantener Write-Ahead y sus asientos.
    ///
    /// Conviene llamarlo al arrancar el nodo luego de reconstruir los estados con
    /// [`ReconstructorWal`](crate::persistencia::ReconstructorWal).
    pub fn registrar_reservas_recuperadas(
        &self,
        huerfanas: &[OperacionHuerfana],
    ) -> Result<(), ErrorReserva> {
        for huerfana in huerfanas {
            let estado_ev = self.estado_de_evento(huerfana.evento_id)?;
            let mut activas = estado_ev.lock()?;
            activas.insert(huerfana.pedido_id, huerfana.asientos.clone());
        }
        Ok(())
    }

    /// Devuelve una referencia al [`GestorWal`] subyacente.
    pub fn wal(&self) -> &Arc<GestorWal> {
        &self.wal
    }

    /// Aplica en disco y RAM un registro replicado recibido desde el Líder en un nodo Follower.
    ///
    /// Es idempotente por `seq`: si el registro ya existía en el WAL local, retorna `Ok(false)`
    /// sin volver a aplicarlo en memoria ni re-replicarlo. Si es nuevo, persiste primero en el
    /// WAL local (`sync_data`) y luego aplica la mutación en el motor en memoria bajo el mismo
    /// lock del evento, devolviendo `Ok(true)`.
    pub fn aplicar_registro_replicado(
        &self,
        registro: &RegistroWalEvento,
    ) -> Result<bool, ErrorReserva> {
        let estado_ev = self.estado_de_evento(registro.evento_id)?;
        let mut activas = estado_ev.lock()?;

        let aplicado = self
            .wal
            .aplicar_replicado(registro)
            .map_err(|_| ErrorReserva::CanalCerrado)?;
        if !aplicado {
            return Ok(false);
        }

        match &registro.tipo {
            TipoOperacionWal::ReservaTemporal { asientos, .. } => {
                let pedido = registro
                    .pedido_id()
                    .ok_or(ErrorReserva::PedidoInconsistente(0))?;
                let resultado = self.motor.reservar_asientos(
                    registro.evento_id,
                    asientos,
                    pedido,
                    registro.timestamp,
                )?;
                Self::purgar_desalojados(&mut activas, pedido, &resultado.asientos);
                activas.insert(pedido, resultado.asientos);
            }
            TipoOperacionWal::VentaConfirmada { .. } => {
                let pedido = registro
                    .pedido_id()
                    .ok_or(ErrorReserva::PedidoInconsistente(0))?;
                let _ = self.motor.confirmar_reserva(registro.evento_id, pedido)?;
                activas.remove(&pedido);
            }
            TipoOperacionWal::ReservaCancelada { .. } => {
                let pedido = registro
                    .pedido_id()
                    .ok_or(ErrorReserva::PedidoInconsistente(0))?;
                self.motor.liberar_reserva(registro.evento_id, pedido)?;
                activas.remove(&pedido);
            }
            TipoOperacionWal::MolineteIngreso {
                ticket_id,
                molinete_id,
            } => {
                let _ = self
                    .motor
                    .validar_ingreso(registro.evento_id, ticket_id, *molinete_id)?;
            }
        }

        Ok(true)
    }

    /// Obtiene (o crea) el `Mutex` dedicado de `evento_id`, soltando el `RwLock` antes de retornar.
    fn estado_de_evento(&self, evento_id: u32) -> Result<Arc<Mutex<ReservasEvento>>, ErrorReserva> {
        {
            let lectura = self.eventos.read()?;
            if let Some(estado) = lectura.get(&evento_id) {
                return Ok(Arc::clone(estado));
            }
        }
        let mut escritura = self.eventos.write()?;
        let estado = escritura
            .entry(evento_id)
            .or_insert_with(|| Arc::new(Mutex::new(HashMap::new())));
        Ok(Arc::clone(estado))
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

    /// Elimina del índice del evento cualquier reserva previa cuyos asientos hayan sido pisados.
    fn purgar_desalojados(
        activas: &mut ReservasEvento,
        pedido_nuevo: PedidoId,
        asientos_nuevos: &[u32],
    ) {
        activas.retain(|&ped, asientos_viejos| {
            if ped == pedido_nuevo {
                return true;
            }
            !asientos_viejos.iter().any(|a| asientos_nuevos.contains(a))
        });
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

    /// Una reserva sin datos del comprador se registra con cliente y monto en cero.
    fn reservar_asientos(
        &self,
        evento_id: u32,
        asientos: &[u32],
        pedido: PedidoId,
        ahora: u64,
    ) -> Result<ResultadoReserva, ErrorReserva> {
        self.reservar_asientos_de_cliente(evento_id, asientos, pedido, 0, 0, ahora)
    }

    /// Reserva y escribe en el WAL, junto con la reserva, el cliente y el monto de la compra.
    fn reservar_asientos_de_cliente(
        &self,
        evento_id: u32,
        asientos: &[u32],
        pedido: PedidoId,
        cliente_id: u32,
        monto: u64,
        ahora: u64,
    ) -> Result<ResultadoReserva, ErrorReserva> {
        let estado_ev = self.estado_de_evento(evento_id)?;
        let mut activas = estado_ev.lock()?;

        let ya_activa = activas.get(&pedido).cloned();
        let resultado = self
            .motor
            .reservar_asientos(evento_id, asientos, pedido, ahora)?;

        // Reintento idempotente de una reserva ya persistida: no duplica línea en el WAL.
        if ya_activa.as_deref() == Some(resultado.asientos.as_slice()) {
            return Ok(resultado);
        }

        // `Evento::reservar` ya desalojó cualquier reserva vencida que solapaba estos asientos.
        Self::purgar_desalojados(&mut activas, pedido, &resultado.asientos);

        let tipo = TipoOperacionWal::ReservaTemporal {
            cliente_id,
            monto,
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
            // Se revierte todavía bajo el lock del evento: ningún otro hilo observó la reserva.
            let _ = self.motor.liberar_reserva(evento_id, pedido);
            return Err(ErrorReserva::PedidoInconsistente(pedido));
        }

        activas.insert(pedido, resultado.asientos.clone());
        Ok(resultado)
    }

    fn confirmar_reserva(
        &self,
        evento_id: u32,
        pedido: PedidoId,
    ) -> Result<Vec<Ticket>, ErrorReserva> {
        let estado_ev = self.estado_de_evento(evento_id)?;
        let mut activas = estado_ev.lock()?;

        if let Some(asientos) = activas.get(&pedido).cloned() {
            // Verdadero Write-Ahead: la reserva está activa y bajo `activas` nadie pudo
            // liberarla ni desalojarla. Persistimos y replicamos ANTES de mutar a `Vendido`.
            let ticket_ids: Vec<String> = asientos
                .iter()
                .map(|&asiento| Ticket::emitir(evento_id, asiento, pedido).ticket_id)
                .collect();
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

            let tickets = self.motor.confirmar_reserva(evento_id, pedido)?;
            activas.remove(&pedido);
            return Ok(tickets);
        }

        // Si no figuraba en `activas`, puede ser una reconfirmación idempotente de un pedido
        // ya vendido (ya en WAL) o un pedido inexistente (`ReservaNoVigente`).
        self.motor.confirmar_reserva(evento_id, pedido)
    }

    fn liberar_reserva(&self, evento_id: u32, pedido: PedidoId) -> Result<(), ErrorReserva> {
        let estado_ev = self.estado_de_evento(evento_id)?;
        let mut activas = estado_ev.lock()?;

        if let Some(asientos) = activas.get(&pedido).cloned() {
            // Verdadero Write-Ahead: escribimos `ReservaCancelada` antes de liberar en RAM.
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

            self.motor.liberar_reserva(evento_id, pedido)?;
            activas.remove(&pedido);
            return Ok(());
        }

        // Si no estaba activa, delegamos al motor (falla con `PedidoYaConfirmado` si estaba
        // vendida, o es no-op idempotente si ya se había liberado).
        self.motor.liberar_reserva(evento_id, pedido)
    }

    fn validar_ingreso(
        &self,
        evento_id: u32,
        ticket_id: &str,
        molinete_id: u32,
    ) -> Result<bool, ErrorReserva> {
        let estado_ev = self.estado_de_evento(evento_id)?;
        let _activas = estado_ev.lock()?;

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
