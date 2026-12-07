//! Despacho de solicitudes NDJSON recibidas en una conexión de cliente.

use crate::cluster::estado_cluster::EstadoCluster;
use crate::cluster::sincronizador_wal::SincronizadorWal;
use crate::cluster::ubicacion_shard::UbicacionShard;
use crate::compra::{
    EstadisticasCompras, GestorPagos, GestorPagosSinCobro, NotificadorMail,
    NotificadorMailSinEnvio, OrquestadorCompra, RegistroCompras, RegistroComprasMultiple,
    RegistroComprasSinRegistro, ResultadoCompra, ResumenCompras, SolicitudCompra,
};
use crate::concurrencia::CacheAnalytics;
use crate::constantes::{PRECIO_ASIENTO_DEFAULT, TIMEOUT_SCATTER_GATHER_MS};
use crate::dominio::error_reserva::ErrorReserva;
use crate::dominio::motor_reserva::MotorReserva;
use crate::dominio::{Evento, PedidoId, ResumenEvento};
use crate::persistencia::MotorConWal;
use crate::protocolo::{
    AnalyticsResponseJson, ComprasAnalyticsJson, EstadoNodoJson, EventoAnalyticsJson,
    EventoResumenJson, IngresoResponseJson, ListarEventosResponseJson, ReservarRequestJson,
    ReservarResponseJson, RespuestaServidor, SolicitudCliente, SugerirResponseJson,
};
use crate::red::resumen_peticion::{resumir_respuesta, resumir_solicitud};
use crate::red::traza_peticiones::TrazaPeticiones;
use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError, RwLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

/// Adaptador entre el protocolo de red y un motor de reservas compartido.
///
/// Sugerir asientos y validar ingresos van directo al motor. Las consultas de cartelera
/// (`ListarEventos`) y métricas (`ConsultarAnalytics`) pasan por [`CacheAnalytics`], que
/// puede reutilizar una foto reciente para no bloquear las operaciones del evento bajo carga
/// de lectores. Una compra pasa por el [`OrquestadorCompra`], que reserva, cobra, confirma o
/// libera y avisa por mail. El pedido que exige el motor lo numera la sesión. El tiempo
/// (`ahora`) se mide en milisegundos desde la época Unix, un origen común a todos los nodos y
/// que sigue valiendo después de un reinicio, así los vencimientos guardados en el WAL se
/// pueden comparar al recuperarlos.
///
/// Vinculada a un cluster (ver [`con_cluster`](Self::con_cluster)), los Followers atienden
/// localmente consultas de solo lectura (`ConsultarEstado`, `ListarEventos`, `SugerirAsientos`)
/// sobre su estado replicado, mientras que las escrituras (`ReservarAsientos`, `ValidarIngreso`)
/// y `ConsultarAnalytics` solo se procesan en el Líder (y nunca mientras el Líder completa su
/// catch-up de promoción); en otro caso responden [`RespuestaServidor::NoSoyLider`].
pub struct SesionCliente {
    motor: Arc<dyn MotorReserva>,
    cache_analytics: CacheAnalytics,
    pagos: Arc<dyn GestorPagos>,
    notificador: Arc<dyn NotificadorMail>,
    registro: Arc<dyn RegistroCompras>,
    estadisticas: Arc<EstadisticasCompras>,
    orquestador: OrquestadorCompra,
    estado_cluster: Option<Arc<RwLock<EstadoCluster>>>,
    promoviendo: Arc<AtomicUsize>,
    ultimo_pedido: Arc<Mutex<PedidoId>>,
    traza: Option<Arc<TrazaPeticiones>>,
    /// Precio por asiento de cada evento cargado en el motor (en caché para no consultar en cada compra).
    precios_eventos: HashMap<u32, u64>,
    /// Referencia opcional al `MotorConWal` para numeración de `PedidoId` por evento.
    motor_wal: Option<Arc<MotorConWal>>,
    /// Ubicación determinística de shards cuando opera en cluster con sharding.
    ubicacion_shard: Option<UbicacionShard>,
    /// Catálogo completo del cluster `(evento_id, nombre, total_asientos, precio)` para scatter-gather.
    catalogo_eventos: Vec<(u32, String, usize, u64)>,
}

impl SesionCliente {
    /// Crea una sesión que delega las operaciones de negocio en el motor indicado.
    ///
    /// Por defecto la caché de analytics está desactivada (`Duration::ZERO`, lectura directa)
    /// para facilitar pruebas deterministas; en producción se activa con
    /// [`con_cache_analytics`](Self::con_cache_analytics). Sin un gestor de pagos real (ver
    /// [`con_pagos`](Self::con_pagos)) las compras no se cobran: se confirman en el acto. Sin un
    /// notificador (ver [`con_notificador`](Self::con_notificador)) no se manda ningún mail, y
    /// sin un registro (ver [`con_registro`](Self::con_registro)) no se anota ninguna compra.
    pub fn nuevo(motor: Arc<dyn MotorReserva>) -> Self {
        let pagos: Arc<dyn GestorPagos> = Arc::new(GestorPagosSinCobro);
        let notificador: Arc<dyn NotificadorMail> = Arc::new(NotificadorMailSinEnvio);
        let registro: Arc<dyn RegistroCompras> = Arc::new(RegistroComprasSinRegistro);
        let estadisticas = Arc::new(EstadisticasCompras::default());
        let cache_analytics =
            CacheAnalytics::nuevo(Arc::clone(&motor), Duration::ZERO, ahora_unix_ms());
        Self {
            orquestador: Self::armar_orquestador(
                &motor,
                &pagos,
                &notificador,
                &registro,
                &estadisticas,
            ),
            motor,
            cache_analytics,
            pagos,
            notificador,
            registro,
            estadisticas,
            estado_cluster: None,
            promoviendo: Arc::new(AtomicUsize::new(0)),
            ultimo_pedido: Arc::new(Mutex::new(0)),
            traza: None,
            precios_eventos: HashMap::new(),
            motor_wal: None,
            ubicacion_shard: None,
            catalogo_eventos: Vec::new(),
        }
    }

    /// Configura el tiempo de vida de la foto cacheada para `ConsultarAnalytics` y
    /// `ListarEventos`, capturando una primera foto síncrona si `ttl > 0`.
    pub fn con_cache_analytics(mut self, ttl: Duration) -> Self {
        self.cache_analytics = CacheAnalytics::nuevo(Arc::clone(&self.motor), ttl, ahora_unix_ms());
        self
    }

    /// Configura el mapa de precios unitarios por identificador de evento.
    ///
    /// Los eventos que no figuren en el mapa usan [`PRECIO_ASIENTO_DEFAULT`].
    pub fn con_precios_eventos(mut self, precios_eventos: HashMap<u32, u64>) -> Self {
        self.precios_eventos = precios_eventos;
        self
    }

    /// Hace que las compras de la sesión se cobren con el gestor de pagos indicado.
    pub fn con_pagos(mut self, pagos: Arc<dyn GestorPagos>) -> Self {
        self.pagos = pagos;
        self.orquestador = self.rearmar_orquestador();
        self
    }

    /// Hace que las compras confirmadas avisen al comprador con el notificador indicado.
    ///
    /// Puede combinarse con [`con_pagos`](Self::con_pagos) y
    /// [`con_registro`](Self::con_registro) en cualquier orden: la sesión recuerda todos y
    /// rearma el orquestador con ellos.
    pub fn con_notificador(mut self, notificador: Arc<dyn NotificadorMail>) -> Self {
        self.notificador = notificador;
        self.orquestador = self.rearmar_orquestador();
        self
    }

    /// Hace que cada cobro resuelto y cada venta confirmada se anoten en el registro indicado,
    /// por ejemplo los logs de los reportes impositivos.
    pub fn con_registro(mut self, registro: Arc<dyn RegistroCompras>) -> Self {
        self.registro = registro;
        self.orquestador = self.rearmar_orquestador();
        self
    }

    /// Hace que cada petición que atiende la sesión se muestre en la traza indicada.
    ///
    /// Sin traza (lo normal) la sesión no hace ningún trabajo extra por esto.
    pub fn con_traza(mut self, traza: Arc<TrazaPeticiones>) -> Self {
        self.traza = Some(traza);
        self
    }

    /// Hace que el próximo pedido de la sesión sea `ultimo + 1`.
    ///
    /// Sirve al arrancar con un estado recuperado (por ejemplo, de un WAL): los pedidos que ya
    /// existen no se pueden repetir, porque el motor identifica cada reserva por su pedido y
    /// un número ya usado se tomaría por un reintento del pedido anterior. Con cero (o sin
    /// llamarlo) el primer pedido es el 1.
    pub fn con_ultimo_pedido(self, ultimo: PedidoId) -> Self {
        Self {
            ultimo_pedido: Arc::new(Mutex::new(ultimo)),
            ..self
        }
    }

    /// Devuelve el contador compartido de pedidos para avanzarlo al aplicar registros replicados.
    pub fn contador_pedidos(&self) -> Arc<Mutex<PedidoId>> {
        Arc::clone(&self.ultimo_pedido)
    }

    /// Arma el orquestador de compra con el motor, el gestor de pagos y el notificador dados.
    ///
    /// Cada compra se anota en dos registros: las estadísticas de la sesión, que alimentan los
    /// analytics, y el `registro` que se haya configurado.
    fn armar_orquestador(
        motor: &Arc<dyn MotorReserva>,
        pagos: &Arc<dyn GestorPagos>,
        notificador: &Arc<dyn NotificadorMail>,
        registro: &Arc<dyn RegistroCompras>,
        estadisticas: &Arc<EstadisticasCompras>,
    ) -> OrquestadorCompra {
        let estadisticas: Arc<dyn RegistroCompras> = Arc::clone(estadisticas) as _;
        let registros = RegistroComprasMultiple::nuevo(vec![estadisticas, Arc::clone(registro)]);
        OrquestadorCompra::nuevo(Arc::clone(motor), Arc::clone(pagos))
            .con_notificador(Arc::clone(notificador))
            .con_registro(Arc::new(registros))
    }

    /// Arma de nuevo el orquestador con las piezas que tiene la sesión.
    fn rearmar_orquestador(&self) -> OrquestadorCompra {
        Self::armar_orquestador(
            &self.motor,
            &self.pagos,
            &self.notificador,
            &self.registro,
            &self.estadisticas,
        )
    }

    /// Vincula la sesión a la copia del estado del cluster que publica
    /// [`NodoControl`](crate::cluster::NodoControl), para que las escrituras y analytics solo
    /// se procesen en el líder (mientras los Followers sirven consultas de solo lectura).
    pub fn con_cluster(mut self, estado: Arc<RwLock<EstadoCluster>>) -> Self {
        self.estado_cluster = Some(estado);
        self
    }

    /// Vincula el contador de barrera de promoción: mientras sea `> 0`, el nuevo Líder
    /// todavía está absorbiendo registros faltantes de sus pares y responde `NoSoyLider`
    /// (sin dirección) a escrituras y analytics para evitar servir estado incompleto.
    pub fn con_promoviendo(mut self, promoviendo: Arc<AtomicUsize>) -> Self {
        self.promoviendo = promoviendo;
        self
    }

    /// Vincula el [`MotorConWal`] para asignar `PedidoId` independientes por evento.
    pub fn con_motor_wal(mut self, motor_wal: Arc<MotorConWal>) -> Self {
        self.motor_wal = Some(motor_wal);
        self
    }

    /// Activa el ruteo y *scatter-gather* por shard con el catálogo completo del cluster.
    pub fn con_sharding(mut self, ubicacion: UbicacionShard, catalogo: &[Evento]) -> Self {
        self.catalogo_eventos = catalogo
            .iter()
            .map(|ev| {
                (
                    ev.id(),
                    ev.nombre().to_owned(),
                    ev.cantidad_asientos(),
                    ev.precio_asiento(),
                )
            })
            .collect();
        self.ubicacion_shard = Some(ubicacion);
        self
    }

    /// Devuelve la redirección al líder del shard de `evento_id` si corresponde.
    fn redireccion_para_evento(
        &self,
        evento_id: Option<u32>,
        requiere_lider: bool,
    ) -> Option<RespuestaServidor> {
        let estado = self
            .estado_cluster
            .as_ref()?
            .read()
            .unwrap_or_else(PoisonError::into_inner);

        if let (Some(ubicacion), Some(ev_id)) = (&self.ubicacion_shard, evento_id) {
            let vivos = estado.ids_vivos();
            let lider_shard = if estado.lider.is_some() {
                ubicacion.lider_con_quorum_vista(ev_id, &vivos)
            } else {
                None
            };
            let direccion = lider_shard
                .and_then(|id| estado.miembros.get(&id))
                .map(|par| par.direccion_clientes());
            if requiere_lider {
                if lider_shard != Some(estado.id_propio) {
                    return Some(RespuestaServidor::no_soy_lider_para_evento(
                        lider_shard,
                        direccion,
                        ev_id,
                    ));
                }
                if self.promoviendo.load(Ordering::Acquire) > 0 {
                    return Some(RespuestaServidor::no_soy_lider_para_evento(
                        lider_shard,
                        None,
                        ev_id,
                    ));
                }
            } else if !ubicacion.es_replica(ev_id, estado.id_propio) {
                return Some(RespuestaServidor::no_soy_lider_para_evento(
                    lider_shard,
                    direccion,
                    ev_id,
                ));
            }
            return None;
        }

        if !requiere_lider {
            return None;
        }
        if !estado.es_lider() {
            return Some(RespuestaServidor::no_soy_lider(
                estado.lider,
                estado.direccion_clientes_lider(),
            ));
        }
        if self.promoviendo.load(Ordering::Acquire) > 0 {
            return Some(RespuestaServidor::no_soy_lider(estado.lider, None));
        }
        None
    }

    /// Asigna el siguiente identificador de pedido: por evento si hay `MotorConWal`, o global
    /// en modo sin WAL.
    fn nuevo_pedido_para_evento(&self, evento_id: u32) -> Result<PedidoId, ErrorReserva> {
        if let Some(motor_wal) = &self.motor_wal {
            return motor_wal.siguiente_pedido_evento(evento_id);
        }
        let mut ultimo = self.ultimo_pedido.lock()?;
        *ultimo += 1;
        Ok(*ultimo)
    }

    /// Reúne resúmenes locales (desde `CacheAnalytics`) y remotos (vía `PedirResumen`) en modo
    /// sharding por evento, marcando como `[no disponible]` los eventos cuyo líder no responda.
    fn recolectar_resumenes(
        &self,
        ahora: u64,
    ) -> Result<(Vec<ResumenEvento>, Option<u64>), ErrorReserva> {
        let foto = self.cache_analytics.obtener(ahora)?;
        let edad_ms = self.cache_analytics.esta_activa().then(|| foto.edad_ms());

        let (Some(ubicacion), Some(estado_lock)) = (&self.ubicacion_shard, &self.estado_cluster)
        else {
            return Ok((foto.resumenes.to_vec(), edad_ms));
        };

        if self.catalogo_eventos.is_empty() {
            return Ok((foto.resumenes.to_vec(), edad_ms));
        }

        let mut mapa_resumenes: HashMap<u32, ResumenEvento> = foto
            .resumenes
            .iter()
            .cloned()
            .map(|r| (r.evento_id, r))
            .collect();

        // Pedir por red (`PedirResumen`) solo los eventos que este nodo no replica localmente,
        // agrupados por líder de shard sin clonar el mapa completo de miembros.
        let solicitudes_remotas: Vec<(String, Vec<u32>)> = {
            let estado = estado_lock.read().unwrap_or_else(PoisonError::into_inner);
            let id_propio = estado.id_propio;
            let vivos = estado.ids_vivos();
            let mut por_lider: HashMap<u32, Vec<u32>> = HashMap::new();
            for &(ev_id, _, _, _) in &self.catalogo_eventos {
                if mapa_resumenes.contains_key(&ev_id) {
                    continue;
                }
                if let Some(lider_id) = ubicacion.lider(ev_id, &vivos) {
                    if lider_id != id_propio {
                        por_lider.entry(lider_id).or_default().push(ev_id);
                    }
                }
            }
            por_lider
                .into_iter()
                .filter_map(|(lider_id, eventos)| {
                    estado
                        .miembros
                        .get(&lider_id)
                        .map(|par| (par.direccion_cluster(), eventos))
                })
                .collect()
        };

        let timeout = Duration::from_millis(TIMEOUT_SCATTER_GATHER_MS);
        for (direccion_lider, eventos_remotos) in solicitudes_remotas {
            if let Ok(remotos) =
                SincronizadorWal::pedir_resumenes(&direccion_lider, eventos_remotos, ahora, timeout)
            {
                for resumen in remotos {
                    mapa_resumenes.insert(resumen.evento_id, resumen);
                }
            }
        }

        // Completar cualquier evento faltante del catálogo como `[no disponible]`.
        let mut resultado = Vec::with_capacity(self.catalogo_eventos.len());
        for (ev_id, nombre, total, precio) in &self.catalogo_eventos {
            if let Some(resumen) = mapa_resumenes.remove(ev_id) {
                resultado.push(resumen);
            } else {
                resultado.push(ResumenEvento {
                    evento_id: *ev_id,
                    nombre: format!("{nombre} [no disponible]"),
                    total: *total,
                    libres: 0,
                    reservados: 0,
                    vendidos: 0,
                    ingresados: 0,
                    precio_asiento: *precio,
                });
            }
        }
        resultado.sort_unstable_by_key(|r| r.evento_id);
        Ok((resultado, edad_ms))
    }

    /// Compra los asientos: reserva, cobra y confirma (o libera) con el orquestador.
    ///
    /// El monto se calcula multiplicando el precio por asiento del evento por la cantidad de asientos.
    fn reservar(&self, solicitud: ReservarRequestJson) -> RespuestaServidor {
        let precio_asiento = self
            .precios_eventos
            .get(&solicitud.evento_id)
            .copied()
            .unwrap_or(PRECIO_ASIENTO_DEFAULT);
        let compra = self
            .nuevo_pedido_para_evento(solicitud.evento_id)
            .and_then(|pedido| {
                let monto = monto_total(precio_asiento, solicitud.asientos.len());
                let mut compra = SolicitudCompra::nuevo(
                    pedido,
                    solicitud.evento_id,
                    solicitud.asientos,
                    solicitud.cliente_id,
                    monto,
                );
                compra.email = solicitud.email;
                let resultado = self.orquestador.comprar(&compra, ahora_unix_ms())?;
                Ok((compra.transaccion_id(), resultado))
            });

        match compra {
            Ok((transaccion_id, resultado)) => respuesta_de_compra(transaccion_id, resultado),
            Err(ErrorReserva::OperacionIncierta(detalle)) => RespuestaServidor::error(format!(
                "Resultado incierto (sin quórum confirmado): {detalle}"
            )),
            Err(error) if es_rechazo_de_negocio(&error) => RespuestaServidor::ResultadoReserva(
                ReservarResponseJson::fallida(error.to_string()),
            ),
            Err(error) => RespuestaServidor::error(error.to_string()),
        }
    }

    /// Estado de este nodo: quién es y a quién reconoce como líder.
    ///
    /// Fuera de un cluster, el nodo es una instancia única y su propio líder.
    fn estado_nodo(&self) -> RespuestaServidor {
        let estado = match &self.estado_cluster {
            Some(estado) => {
                let estado = estado.read().unwrap_or_else(PoisonError::into_inner);
                EstadoNodoJson::nuevo(
                    Some(estado.id_propio),
                    estado.es_lider(),
                    estado.lider,
                    estado.direccion_clientes_lider(),
                )
            }
            None => EstadoNodoJson::nuevo(None, true, None, None),
        };
        RespuestaServidor::EstadoNodo(estado)
    }

    /// Arma la respuesta de analytics: las métricas de cada evento y los contadores del nodo.
    ///
    /// Lee la foto desde [`CacheAnalytics`] para no bloquear las operaciones sobre los eventos.
    /// La recaudación de un evento es el precio por asiento por las entradas vendidas, igual
    /// que el monto que se cobra en cada compra.
    fn analytics(&self) -> RespuestaServidor {
        match self.recolectar_resumenes(ahora_unix_ms()) {
            Ok((resumenes, edad_ms)) => {
                let mut respuesta = AnalyticsResponseJson::nuevo(
                    resumenes.iter().map(evento_analytics_json).collect(),
                    compras_analytics_json(&self.estadisticas.resumen()),
                );
                if let Some(edad) = edad_ms {
                    respuesta = respuesta.con_edad_ms(edad);
                }
                RespuestaServidor::Analytics(respuesta)
            }
            Err(error) => RespuestaServidor::error(error.to_string()),
        }
    }

    /// Procesa una línea NDJSON y devuelve una respuesta NDJSON sin salto de línea.
    ///
    /// Los errores de deserialización, de negocio y de serialización se transforman
    /// en una respuesta `Error`, por lo que el servidor puede conservar abierta la
    /// conexión para recibir la siguiente petición.
    pub fn procesar_linea(&self, linea: &str) -> String {
        let inicio = Instant::now();
        let (resumen, respuesta) = match serde_json::from_str::<SolicitudCliente>(linea) {
            Ok(solicitud) => {
                // El resumen se arma solo si hay traza, y antes de consumir la solicitud.
                let resumen = self
                    .traza
                    .as_ref()
                    .and_then(|_| resumir_solicitud(&solicitud));
                (resumen, self.procesar_solicitud(solicitud))
            }
            Err(error) => (
                self.traza
                    .as_ref()
                    .map(|_| String::from("(solicitud inválida)")),
                RespuestaServidor::error(format!("Solicitud inválida: {error}")),
            ),
        };
        if let (Some(traza), Some(resumen)) = (&self.traza, resumen) {
            traza.registrar(&resumen, &resumir_respuesta(&respuesta), inicio.elapsed());
        }

        match serde_json::to_string(&respuesta) {
            Ok(linea_respuesta) => linea_respuesta,
            Err(error) => {
                format!(
                    r#"{{"tipo":"Error","mensaje":"No se pudo serializar la respuesta: {error}"}}"#
                )
            }
        }
    }

    /// Ejecuta una solicitud ya deserializada contra el motor de reservas.
    ///
    /// En modo cluster, las consultas de solo lectura (`ConsultarEstado`, `ListarEventos` y
    /// `SugerirAsientos`) se atienden localmente en cualquier nodo (Líder o Follower); las
    /// escrituras (`ReservarAsientos`, `ValidarIngreso`) y `ConsultarAnalytics` requieren que
    /// el nodo local sea Líder activo y no esté en barrera de promoción.
    pub fn procesar_solicitud(&self, solicitud: SolicitudCliente) -> RespuestaServidor {
        match &solicitud {
            SolicitudCliente::ReservarAsientos(req) => {
                if let Some(redireccion) = self.redireccion_para_evento(Some(req.evento_id), true) {
                    return redireccion;
                }
            }
            SolicitudCliente::ValidarIngreso(req) => {
                if let Some(redireccion) = self.redireccion_para_evento(Some(req.evento_id), true) {
                    return redireccion;
                }
            }
            SolicitudCliente::SugerirAsientos(req) => {
                if let Some(redireccion) = self.redireccion_para_evento(Some(req.evento_id), false)
                {
                    return redireccion;
                }
            }
            SolicitudCliente::ConsultarAnalytics if self.ubicacion_shard.is_none() => {
                if let Some(redireccion) = self.redireccion_para_evento(None, true) {
                    return redireccion;
                }
            }
            _ => {}
        }

        match solicitud {
            SolicitudCliente::ConsultarEstado => self.estado_nodo(),
            SolicitudCliente::ConsultarAnalytics => self.analytics(),
            SolicitudCliente::ListarEventos => self
                .recolectar_resumenes(ahora_unix_ms())
                .map(|(resumenes, _)| {
                    RespuestaServidor::EventosListados(ListarEventosResponseJson::nuevo(
                        resumenes.iter().map(evento_resumen_json).collect(),
                    ))
                })
                .unwrap_or_else(|error| RespuestaServidor::error(error.to_string())),
            SolicitudCliente::SugerirAsientos(solicitud) => self
                .motor
                .sugerir_asientos(
                    solicitud.evento_id,
                    solicitud.cantidad as usize,
                    ahora_unix_ms(),
                )
                .map(|sugerencia| {
                    RespuestaServidor::AsientosSugeridos(SugerirResponseJson::nuevo(
                        solicitud.evento_id,
                        sugerencia.asientos,
                    ))
                })
                .unwrap_or_else(|error| RespuestaServidor::error(error.to_string())),
            SolicitudCliente::ReservarAsientos(solicitud) => self.reservar(solicitud),
            SolicitudCliente::ValidarIngreso(solicitud) => self
                .motor
                .validar_ingreso(
                    solicitud.evento_id,
                    &solicitud.ticket_id,
                    solicitud.molinete_id,
                )
                .map(|permitido| {
                    if permitido {
                        RespuestaServidor::ResultadoIngreso(IngresoResponseJson::concedido())
                    } else {
                        RespuestaServidor::ResultadoIngreso(IngresoResponseJson::denegado(
                            "Ticket inválido, de otro evento o ya utilizado",
                        ))
                    }
                })
                .unwrap_or_else(|error| RespuestaServidor::error(error.to_string())),
        }
    }
}

/// Milisegundos transcurridos desde la época Unix: el `ahora` que se le pasa al motor.
///
/// Es el reloj de pared, así que puede saltar si el sistema ajusta la hora. El dominio lo
/// tolera: un `ahora` desordenado solo cambia si una reserva se ve vencida un instante
/// antes o después (ver las reglas del dominio). Si el reloj estuviera antes de 1970 se
/// devuelve 0.
fn ahora_unix_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|desde_epoca| u64::try_from(desde_epoca.as_millis()).unwrap_or(u64::MAX))
        .unwrap_or(0)
}

/// Traduce el resumen de un evento del dominio al mensaje de la cartelera.
///
/// Las cantidades pasan de `usize` a `u64`, que siempre alcanza.
fn evento_resumen_json(resumen: &ResumenEvento) -> EventoResumenJson {
    let a_u64 = |cantidad: usize| u64::try_from(cantidad).unwrap_or(u64::MAX);
    EventoResumenJson::nuevo(
        resumen.evento_id,
        resumen.nombre.clone(),
        a_u64(resumen.total),
        a_u64(resumen.libres),
        a_u64(resumen.reservados),
        a_u64(resumen.vendidos),
    )
}

/// Traduce el estado de un evento del dominio a sus métricas de analytics.
fn evento_analytics_json(resumen: &ResumenEvento) -> EventoAnalyticsJson {
    let a_u64 = |cantidad: usize| u64::try_from(cantidad).unwrap_or(u64::MAX);
    EventoAnalyticsJson {
        evento_id: resumen.evento_id,
        nombre: resumen.nombre.clone(),
        asientos_totales: a_u64(resumen.total),
        asientos_libres: a_u64(resumen.libres),
        asientos_reservados: a_u64(resumen.reservados),
        entradas_vendidas: a_u64(resumen.vendidos),
        ingresados: a_u64(resumen.ingresados),
        pendientes_de_ingreso: a_u64(resumen.vendidos.saturating_sub(resumen.ingresados)),
        recaudacion: monto_total(resumen.precio_asiento, resumen.vendidos),
    }
}

/// Traduce los contadores de compras del nodo al mensaje de analytics.
fn compras_analytics_json(resumen: &ResumenCompras) -> ComprasAnalyticsJson {
    ComprasAnalyticsJson {
        cobros_aprobados: resumen.cobros_aprobados,
        cobros_rechazados: resumen.cobros_rechazados,
        cobros_inciertos: resumen.cobros_inciertos,
        ventas_confirmadas: resumen.ventas_confirmadas,
        entradas_vendidas: resumen.entradas_vendidas,
        recaudacion: resumen.recaudacion,
    }
}

/// Monto total de una compra o recaudación: precio unitario por cantidad de asientos.
fn monto_total(precio_asiento: u64, cantidad_asientos: usize) -> u64 {
    let cantidad = u64::try_from(cantidad_asientos).unwrap_or(u64::MAX);
    precio_asiento.saturating_mul(cantidad)
}

/// Traduce el resultado de una compra a la respuesta que recibe el cliente.
///
/// El protocolo solo distingue éxito de falla: los casos de falla se diferencian
/// por el mensaje.
fn respuesta_de_compra(transaccion_id: String, resultado: ResultadoCompra) -> RespuestaServidor {
    let respuesta = match resultado {
        ResultadoCompra::Confirmada { tickets, .. } => ReservarResponseJson::exitosa(
            transaccion_id,
            tickets.into_iter().map(|ticket| ticket.ticket_id).collect(),
        ),
        ResultadoCompra::Rechazada { motivo } => {
            ReservarResponseJson::fallida(format!("Pago rechazado: {motivo}"))
        }
        ResultadoCompra::PagoIncierto { pedido, motivo } => ReservarResponseJson::fallida(format!(
            "No se pudo confirmar el cobro del pedido {pedido}; la compra quedó pendiente: {motivo}"
        )),
        ResultadoCompra::ConfirmacionFallida { pedido, motivo } => ReservarResponseJson::fallida(
            format!("Se cobró el pedido {pedido} pero no se pudo confirmar la compra: {motivo}"),
        ),
    };
    RespuestaServidor::ResultadoReserva(respuesta)
}

/// Indica si el error es un rechazo esperable de la compra (asientos inválidos o ya
/// tomados) y no una falla del sistema.
fn es_rechazo_de_negocio(error: &ErrorReserva) -> bool {
    matches!(
        error,
        ErrorReserva::SolicitudVacia
            | ErrorReserva::AsientoInexistente(_)
            | ErrorReserva::AsientosDuplicados(_)
            | ErrorReserva::AsientoNoDisponible(_)
    )
}
