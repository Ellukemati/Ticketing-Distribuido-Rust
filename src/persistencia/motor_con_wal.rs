//! Decorador transaccional de [`MotorTransaccional`] con Sharded WAL sin locks durante I/O.

use crate::dominio::{
    ErrorReserva, Evento, MotorReserva, MotorTransaccional, OperacionMotor, PedidoId, Preparacion,
    ResultadoReserva, ResumenEvento, Sugerencia, Ticket,
};
use crate::persistencia::aplicador_commits::AplicadorCommits;
use crate::persistencia::error_persistencia::ErrorPersistencia;
use crate::persistencia::estado_compra_wal::EstadoCompraWal;
use crate::persistencia::gestor_wal::GestorWal;
use crate::persistencia::operacion_huerfana::OperacionHuerfana;
use crate::persistencia::reconstructor_wal::ReconstructorWal;
use crate::persistencia::registro_wal_evento::RegistroWalEvento;
use crate::persistencia::replicador_wal::ReplicadorWal;
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

/// Envuelve cualquier [`MotorTransaccional`] para ejecutar el pipeline *preparar → WAL → replicar → completar*
/// sin retener jamás un lock de dominio durante I/O de disco o de red.
///
/// # Propiedades clave
/// - **Cero locks durante I/O:** `preparar` marca el recurso como tentativo bajo un lock corto
///   (o CAS atómico en molinetes) y lo suelta antes de enviar la escritura al actor
///   [`EscritorWal`](crate::persistencia::EscritorWal) y antes de esperar quórum en red.
/// - **Sin índice duplicado de reservas:** `cliente_id`, `monto` y `asientos` viven directamente
///   en [`Evento`] (sin mantener un mapa `activas` ni un `Mutex` adicional por evento).
/// - **Sin revocar `seq`:** si no se alcanza quórum dentro del timeout, el registro permanece
///   pendiente sin truncar ni reutilizar `seq`, y se responde [`ErrorReserva::OperacionIncierta`].
/// - **Separación persistir vs aplicar en réplicas:** las réplicas persisten en disco al recibir
///   `SyncWal` pero solo aplican en RAM los registros con `seq <= commit_seq`.
pub struct MotorConWal {
    motor: Arc<dyn MotorTransaccional>,
    wal: Arc<GestorWal>,
    aplicador: AplicadorCommits,
    replicador: Option<Arc<dyn ReplicadorWal>>,
    epoca_actual: Arc<AtomicU64>,
    /// Plantillas limpias de eventos para reconstruir un único evento en RAM ante `Divergencia`.
    eventos_base: Mutex<HashMap<u32, Evento>>,
}

impl MotorConWal {
    /// Construye un motor persistente local combinando un [`MotorTransaccional`] y un [`GestorWal`].
    pub fn nuevo(motor: Arc<dyn MotorTransaccional>, wal: Arc<GestorWal>) -> Self {
        let aplicador = AplicadorCommits::nuevo(Arc::clone(&motor));
        Self {
            motor,
            wal,
            aplicador,
            replicador: None,
            epoca_actual: Arc::new(AtomicU64::new(0)),
            eventos_base: Mutex::new(HashMap::new()),
        }
    }

    /// Construye un motor persistente con replicación semi-sincrónica hacia las réplicas.
    pub fn con_replicador(
        motor: Arc<dyn MotorTransaccional>,
        wal: Arc<GestorWal>,
        replicador: Arc<dyn ReplicadorWal>,
    ) -> Self {
        let aplicador = AplicadorCommits::nuevo(Arc::clone(&motor));
        Self {
            motor,
            wal,
            aplicador,
            replicador: Some(replicador),
            epoca_actual: Arc::new(AtomicU64::new(0)),
            eventos_base: Mutex::new(HashMap::new()),
        }
    }

    /// Registra las plantillas base de eventos (sin mutaciones) para permitir reconstruir en RAM
    /// un único evento si se detecta divergencia al reincorporarse al cluster.
    pub fn con_eventos_base(self, eventos_base: Vec<Evento>) -> Self {
        {
            let mut mapa = self
                .eventos_base
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            for evento in eventos_base {
                mapa.insert(evento.id(), evento);
            }
        }
        self
    }

    /// Inicializa el `commit_seq` conocido de `evento_id` tras la recuperación inicial desde WAL.
    pub fn inicializar_commit_evento(&self, evento_id: u32, commit_seq: u64) {
        self.aplicador.inicializar_evento(evento_id, commit_seq);
    }

    /// Actualiza la época activa (ronda de vista del cluster) para futuras escrituras y *fencing*.
    pub fn actualizar_epoca(&self, epoca: u64) {
        self.epoca_actual.fetch_max(epoca, Ordering::AcqRel);
        self.wal.actualizar_epoca(epoca);
    }

    /// Época activa actual del motor.
    pub fn epoca_actual(&self) -> u64 {
        self.epoca_actual.load(Ordering::Acquire)
    }

    /// Devuelve el `commit_seq` actual de `evento_id`.
    pub fn commit_seq(&self, evento_id: u32) -> u64 {
        self.aplicador.commit_seq(evento_id)
    }

    /// Conservado por compatibilidad: las reservas recuperadas (con `cliente_id` y `monto`) ya
    /// viven directamente dentro de [`Evento`] desde [`ReconstructorWal`].
    pub fn registrar_reservas_recuperadas(
        &self,
        _huerfanas: &[OperacionHuerfana],
    ) -> Result<(), ErrorReserva> {
        Ok(())
    }

    /// Devuelve una instantánea de todas las reservas temporales comprometidas actualmente en vuelo.
    pub fn huerfanas_activas(&self) -> Vec<OperacionHuerfana> {
        self.motor.reservas_en_vuelo()
    }

    /// Devuelve una referencia al [`GestorWal`] subyacente.
    pub fn wal(&self) -> &Arc<GestorWal> {
        &self.wal
    }

    /// Consulta el estado histórico de una compra (`transaccion_id`) directamente desde el WAL.
    pub fn consultar_estado_compra(
        &self,
        evento_id: u32,
        transaccion_id: &str,
    ) -> Result<EstadoCompraWal, ErrorPersistencia> {
        self.wal.consultar_estado_compra(evento_id, transaccion_id)
    }

    /// Asigna el siguiente [`PedidoId`] monotónico local a `evento_id` (contador por evento).
    pub fn siguiente_pedido_evento(&self, evento_id: u32) -> Result<PedidoId, ErrorReserva> {
        self.motor.siguiente_pedido_evento(evento_id)
    }

    /// Devuelve el resumen de un único evento en el instante `ahora` (para `PedirResumen`).
    pub fn resumen_evento(
        &self,
        evento_id: u32,
        ahora: u64,
    ) -> Result<ResumenEvento, ErrorReserva> {
        self.motor.resumen_evento(evento_id, ahora)
    }

    /// Aplica un registro replicado asumiendo `commit_seq = registro.seq` (compatibilidad con tests
    /// que no propagan `commit_seq` por separado).
    pub fn aplicar_registro_replicado(
        &self,
        registro: &RegistroWalEvento,
    ) -> Result<bool, ErrorReserva> {
        self.aplicar_registro_replicado_con_commit(registro, registro.seq)
            .map_err(|_| ErrorReserva::CanalCerrado)
    }

    /// Igual que [`aplicar_registro_replicado`](Self::aplicar_registro_replicado), preservando
    /// el [`ErrorPersistencia`] original.
    pub fn aplicar_registro_replicado_wal(
        &self,
        registro: &RegistroWalEvento,
    ) -> Result<bool, ErrorPersistencia> {
        self.aplicar_registro_replicado_con_commit(registro, registro.seq)
    }

    /// Aplica un registro replicado en una réplica:
    ///
    /// 1. Persiste el registro en el actor [`EscritorWal`](crate::persistencia::EscritorWal)
    ///    verificando *fencing* por época e idempotencia por `(seq, epoca)`, truncando el sufijo
    ///    no comprometido si llega una época mayor. **Sin locks de dominio**.
    /// 2. Aplica en RAM únicamente los registros con `seq <= commit_seq_lider`.
    pub fn aplicar_registro_replicado_con_commit(
        &self,
        registro: &RegistroWalEvento,
        commit_seq_lider: u64,
    ) -> Result<bool, ErrorPersistencia> {
        let (persistido_nuevo, comprometidos) = self
            .wal
            .escritor()
            .aplicar_replicado(registro.clone(), commit_seq_lider)?;
        if !comprometidos.is_empty() {
            self.aplicador
                .aplicar_comprometidos(&comprometidos)
                .map_err(|e| ErrorPersistencia::Recuperacion(e.to_string()))?;
            for reg in &comprometidos {
                if let Some(pedido) = reg.pedido_id() {
                    self.motor
                        .actualizar_ultimo_pedido_evento(reg.evento_id, pedido);
                }
            }
        }
        Ok(persistido_nuevo || !comprometidos.is_empty())
    }

    /// Aplica un registro histórico recibido por *catch-up* (`PedirSync`): acepta registros de
    /// épocas `<= epoca_maxima` y aplica en RAM únicamente los que alcancen `commit_seq_lider`.
    pub fn aplicar_catchup_con_commit(
        &self,
        registro: &RegistroWalEvento,
        commit_seq_lider: u64,
    ) -> Result<bool, ErrorPersistencia> {
        let (persistido_nuevo, comprometidos) = self
            .wal
            .escritor()
            .aplicar_catchup(registro.clone(), commit_seq_lider)?;
        self.aplicar_comprometidos_en_ram(&comprometidos)?;
        Ok(persistido_nuevo || !comprometidos.is_empty())
    }

    /// Aplica un lote contiguo de registros recibidos por `SyncWalLote` con un único `sync_data`.
    pub fn aplicar_lote_replicado_con_commit(
        &self,
        registros: Vec<RegistroWalEvento>,
        commit_seq_lider: u64,
    ) -> Result<bool, ErrorPersistencia> {
        let (persistido_nuevo, comprometidos) = self
            .wal
            .escritor()
            .aplicar_lote_replicado(registros, commit_seq_lider)?;
        self.aplicar_comprometidos_en_ram(&comprometidos)?;
        Ok(persistido_nuevo || !comprometidos.is_empty())
    }

    /// Aplica en RAM los registros recién comprometidos y actualiza el contador de `PedidoId`.
    fn aplicar_comprometidos_en_ram(
        &self,
        comprometidos: &[RegistroWalEvento],
    ) -> Result<(), ErrorPersistencia> {
        if !comprometidos.is_empty() {
            self.aplicador
                .aplicar_comprometidos(comprometidos)
                .map_err(|e| ErrorPersistencia::Recuperacion(e.to_string()))?;
            for reg in comprometidos {
                if let Some(pedido) = reg.pedido_id() {
                    self.motor
                        .actualizar_ultimo_pedido_evento(reg.evento_id, pedido);
                }
            }
        }
        Ok(())
    }

    /// Avanza el `commit_seq` de un evento al recibir un anuncio `AvanzarCommit` del líder del shard.
    pub fn avanzar_commit_remoto(
        &self,
        evento_id: u32,
        epoca: u64,
        commit_seq: u64,
    ) -> Result<usize, ErrorPersistencia> {
        let comprometidos = self
            .wal
            .escritor()
            .avanzar_commit(evento_id, epoca, commit_seq)?;
        let cantidad = comprometidos.len();
        self.aplicar_comprometidos_en_ram(&comprometidos)?;
        Ok(cantidad)
    }

    /// Compromete y aplica en RAM todos los registros locales de `evento_id` hasta su `ultimo_seq`
    /// al asumir como nuevo líder de un shard tras recoger registros de las réplicas.
    pub fn comprometer_pendientes_locales(
        &self,
        evento_id: u32,
    ) -> Result<usize, ErrorPersistencia> {
        let comprometidos = self.wal.escritor().comprometer_local(evento_id)?;
        let ultimo_seq = self.wal.ultimo_seq(evento_id)?;
        self.aplicador
            .completar_o_aplicar_pendientes(evento_id, ultimo_seq, &comprometidos);
        for reg in &comprometidos {
            if let Some(pedido) = reg.pedido_id() {
                self.motor
                    .actualizar_ultimo_pedido_evento(reg.evento_id, pedido);
            }
        }
        Ok(comprometidos.len())
    }

    /// Resuelve una divergencia reportada por el líder: trunca el WAL de `evento_id`
    /// hasta `hasta_seq` y reconstruye en RAM **únicamente ese evento**.
    pub fn resolver_divergencia(
        &self,
        evento_id: u32,
        hasta_seq: u64,
    ) -> Result<(), ErrorPersistencia> {
        self.wal.escritor().truncar_hasta(evento_id, hasta_seq)?;
        let evento_base = {
            let mapa = self
                .eventos_base
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            mapa.get(&evento_id).cloned()
        };
        if let Some(base) = evento_base {
            let recuperado = ReconstructorWal::reconstruir_evento(&self.wal, base)?;
            self.motor
                .reemplazar_evento(recuperado.estado)
                .map_err(|e| ErrorPersistencia::Recuperacion(e.to_string()))?;
            self.aplicador
                .reiniciar_evento(evento_id, recuperado.ultimo_seq);
        } else {
            self.aplicador.reiniciar_evento(evento_id, hasta_seq);
        }
        Ok(())
    }

    /// Ejecuta el pipeline completo (*preparar → escribir WAL → replicar → completar*) sin
    /// sostener ningún lock de dominio durante I/O.
    fn ejecutar_pipeline(&self, op: OperacionMotor) -> Result<Preparacion, ErrorReserva> {
        let prep = self.motor.preparar(op)?;
        let Some(tipo_wal) = prep.tipo_wal.clone() else {
            return Ok(prep);
        };

        // Paso 2: encolar y persistir en el actor escritor (SIN ningún lock de dominio).
        let (registro, commit_previo, turno) = match self.wal.escritor().escribir_local(
            prep.evento_id,
            prep.timestamp,
            prep.transaccion_id.clone(),
            tipo_wal,
        ) {
            Ok(resultado) => resultado,
            Err(_) => {
                self.motor.descartar(&prep);
                return Err(ErrorReserva::CanalCerrado);
            }
        };

        self.aplicador
            .registrar_pendiente(registro.seq, prep.clone());

        // Paso 3: replicar con quórum en orden de `turno`/`seq` (SIN ningún lock de dominio).
        if let Some(replicador) = &self.replicador {
            if let Err(err) = replicador.replicar_con_orden(&registro, commit_previo, turno) {
                // NUNCA revocar el registro ni reutilizar `seq`. El recurso permanece en
                // estado tentativo hasta que el cluster converja o cambie la vista.
                return Err(ErrorReserva::OperacionIncierta(err.to_string()));
            }
        }

        // Paso 4: comprometer en WAL y aplicar transición final en RAM en orden de `seq` (infalible).
        let _ =
            self.wal
                .escritor()
                .avanzar_commit(registro.evento_id, registro.epoca, registro.seq);
        self.aplicador
            .completar_hasta(registro.evento_id, registro.seq);

        if let Some(replicador) = &self.replicador {
            replicador.anunciar_commit(registro.evento_id, registro.epoca, registro.seq);
        }

        Ok(prep)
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
        self.reservar_asientos_de_cliente(evento_id, asientos, pedido, 0, 0, ahora)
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
        let prep = self.ejecutar_pipeline(OperacionMotor::Reservar {
            evento_id,
            asientos: asientos.to_vec(),
            pedido,
            cliente_id,
            monto,
            ahora,
        })?;
        prep.resultado_reserva
            .ok_or(ErrorReserva::PedidoInconsistente(pedido))
    }

    fn confirmar_reserva(
        &self,
        evento_id: u32,
        pedido: PedidoId,
    ) -> Result<Vec<Ticket>, ErrorReserva> {
        let prep = self.ejecutar_pipeline(OperacionMotor::Confirmar { evento_id, pedido })?;
        Ok(prep.tickets)
    }

    fn liberar_reserva(&self, evento_id: u32, pedido: PedidoId) -> Result<(), ErrorReserva> {
        let _ = self.ejecutar_pipeline(OperacionMotor::Liberar { evento_id, pedido })?;
        Ok(())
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
        let prep = self.ejecutar_pipeline(OperacionMotor::ValidarIngreso {
            evento_id,
            ticket_id: ticket_id.to_owned(),
            molinete_id,
        })?;
        Ok(prep.ingreso_permitido)
    }
}
