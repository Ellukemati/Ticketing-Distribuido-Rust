//! Punto de entrada del nodo backend de venta y validación de tickets.

use std::env;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, PoisonError};
use std::thread;
use std::time::Duration;
use tp_besteffort::cluster::{
    AplicadorWal, EstadoCluster, MonitorHeartbeat, NodoControl, ReplicadorCluster, ServidorControl,
    SincronizadorWal, UbicacionShard,
};
use tp_besteffort::compra::{
    ConfiguracionColaMail, GestorPagosTcp, NotificadorMailEnCola, NotificadorMailTcp,
};
use tp_besteffort::concurrencia::MotorDesacoplado;
use tp_besteffort::constantes::{
    HOST_LOCAL_ESCUCHA, PREFIJO_LOG_MAILS_FALLIDOS_NODO, TIMEOUT_REPLICACION_MS_DEFAULT,
};
use tp_besteffort::dominio::{MotorReserva, PedidoId};
use tp_besteffort::persistencia::{
    GestorWal, LoggerBatch, MotorConWal, RegistroComprasBatch, ReplicadorWal, ResolutorHuerfanas,
};
use tp_besteffort::red::{
    AplicadorWalNodo, ConfigRed, MotorRecuperado, ServidorTcpAsync, SesionCliente, TrazaPeticiones,
};

/// Inicia el nodo backend: con cluster, el plano de control y el puerto de clientes;
/// sin cluster, solo el puerto de clientes como instancia única.
fn main() -> Result<(), String> {
    let argumentos: Vec<String> = env::args().collect();
    let config = ConfigRed::desde_argumentos(&argumentos)?;
    let (sesion, motor_wal, descripcion) = crear_sesion(&config)?;

    if config.nodos_cluster.is_empty() {
        let direccion = format!("{}:{}", HOST_LOCAL_ESCUCHA, config.puerto_clientes);
        let descripcion = format!("instancia única; {descripcion}");
        return servir_clientes(Arc::new(sesion), direccion, descripcion);
    }

    iniciar_cluster(&config, sesion, motor_wal, &descripcion)
}

/// Resultado de armar el motor del nodo al arrancar: motor, referencia WAL opcional,
/// último pedido usado y descripción para consola.
type MotorInicial = (
    Arc<dyn MotorReserva>,
    Option<Arc<MotorConWal>>,
    PedidoId,
    String,
);

/// Resultado de armar la sesión del nodo al arrancar.
type SesionInicial = (SesionCliente, Option<Arc<MotorConWal>>, String);

/// Arma el motor de reservas del nodo y devuelve también el `MotorConWal` (si está activo),
/// el último pedido ya usado y una descripción del arranque.
///
/// La cartelera sale de `[cartelera]` / `[evento_N]` del archivo de configuración (o del
/// evento default si esa sección no está). Con WAL (lo normal), el estado se recupera de
/// `{dir_datos}/nodo_{id}/` y cada operación se escribe en disco (y se replica con quórum de
/// mayoría si hay cluster) antes de confirmarse. Con `--sin-wal` el estado vive solo en memoria.
fn crear_motor(config: &ConfigRed) -> Result<MotorInicial, String> {
    let ubicacion = if config.nodos_cluster.is_empty() {
        None
    } else {
        Some(UbicacionShard::desde_pares(
            &config.nodos_cluster,
            config.factor_replicacion,
        ))
    };
    let eventos: Vec<_> = match &ubicacion {
        Some(ub) => config
            .eventos
            .iter()
            .filter(|ev| ub.es_replica(ev.id(), config.id_nodo))
            .cloned()
            .collect(),
        None => config.eventos.clone(),
    };
    let ttl_ms = config.ttl_reserva_segundos.saturating_mul(1_000);
    if !config.usar_wal {
        let motor: Arc<dyn MotorReserva> =
            Arc::new(MotorDesacoplado::nuevo(eventos).con_ttl_ms(ttl_ms));
        return Ok((motor, None, 0, String::from("sin WAL")));
    }

    let wal = GestorWal::para_nodo(&config.dir_datos, config.id_nodo)
        .map_err(|error| format!("No se pudo abrir el WAL en '{}': {error}", config.dir_datos))?;
    let directorio = wal.directorio().display().to_string();

    let (replicador, desc_quorum): (Option<Arc<dyn ReplicadorWal>>, String) = match &ubicacion {
        None => (None, String::new()),
        Some(ub) => {
            let rep = ReplicadorCluster::desde_nodos(config.id_nodo, &config.nodos_cluster)
                .con_sharding(ub.clone());
            let acks = rep.acks_requeridos();
            let r_ef = ub.r_efectivo();
            (
                Some(Arc::new(rep)),
                format!(", sharding R={r_ef}, quórum {acks} ACK(s)"),
            )
        }
    };

    let recuperado =
        MotorRecuperado::desde_wal_con_opciones(Arc::new(wal), eventos, replicador, ttl_ms)?;
    let descripcion = format!(
        "WAL en {directorio} ({} registros recuperados, {} reservas en vuelo{desc_quorum})",
        recuperado.registros_aplicados,
        recuperado.huerfanas.len()
    );
    Ok((
        recuperado.motor,
        Some(recuperado.motor_wal),
        recuperado.ultimo_pedido,
        descripcion,
    ))
}

/// Construye la sesión del nodo con su motor, sus cobros, sus avisos por mail y su registro
/// para los reportes, y devuelve la descripción de cómo quedó, para el arranque.
///
/// Con `--sin-pagos` las compras no se cobran y se confirman en el acto. Con `--sin-mail`
/// las compras confirmadas no mandan ningún mail. Con `--sin-batch` no se anotan para los
/// reportes impositivos.
fn crear_sesion(config: &ConfigRed) -> Result<SesionInicial, String> {
    let (motor, motor_wal, ultimo_pedido, wal) = crear_motor(config)?;
    let precios_eventos = config
        .eventos
        .iter()
        .map(|evento| (evento.id(), evento.precio_asiento()))
        .collect();
    let mut sesion = SesionCliente::nuevo(motor)
        .con_cache_analytics(Duration::from_millis(config.cache_analytics_ms))
        .con_precios_eventos(precios_eventos)
        .con_ultimo_pedido(ultimo_pedido);
    if let Some(ref mw) = motor_wal {
        sesion = sesion.con_motor_wal(Arc::clone(mw));
    }
    let cache_analytics = if config.cache_analytics_ms == 0 {
        String::from("sin caché analytics")
    } else {
        format!("caché analytics {} ms", config.cache_analytics_ms)
    };
    let (sesion, cobros) = con_cobros(sesion, config);
    let (sesion, mails) = con_mails(sesion, config)?;
    let (sesion, batch) = con_batch(sesion, config)?;
    let (sesion, traza) = con_traza(sesion, config);
    Ok((
        sesion,
        motor_wal,
        format!("{wal}; {cache_analytics}; {cobros}; {mails}; {batch}; {traza}"),
    ))
}

/// Configura la traza por consola de las peticiones que atiende el nodo.
///
/// Con `--trazar`, las peticiones se muestran con su respuesta y lo que tardó, sin frenar a quien
/// las atiende, y las ráfagas se pliegan en un resumen. Con `--trazar-todo` se muestra una línea
/// por cada petición (ver [`TrazaPeticiones`]).
fn con_traza(sesion: SesionCliente, config: &ConfigRed) -> (SesionCliente, String) {
    if !config.trazar_peticiones {
        return (sesion, String::from("sin traza de peticiones"));
    }
    let traza =
        TrazaPeticiones::sobre_stdout(format!("nodo {}", config.id_nodo), !config.trazar_todo);
    (
        sesion.con_traza(Arc::new(traza)),
        String::from("con traza de peticiones"),
    )
}

/// Configura el cobro de las compras y devuelve su descripción para el arranque.
fn con_cobros(sesion: SesionCliente, config: &ConfigRed) -> (SesionCliente, String) {
    if !config.cobrar {
        return (sesion, String::from("sin cobros"));
    }

    let timeout = Duration::from_millis(config.timeout_cobro_ms);
    let pagos = GestorPagosTcp::nuevo(config.direccion_pagos.clone(), timeout);
    let descripcion = format!(
        "cobros en {} (timeout {} ms)",
        config.direccion_pagos, config.timeout_cobro_ms
    );
    (sesion.con_pagos(Arc::new(pagos)), descripcion)
}

/// Configura el aviso por mail y devuelve su descripción para el arranque.
///
/// El envío por TCP va envuelto en una cola con hilos propios, así que un servicio de mail
/// lento o caído no frena a los workers que atienden a los clientes. Cada nodo registra sus
/// mails no entregados en su propio archivo.
fn con_mails(sesion: SesionCliente, config: &ConfigRed) -> Result<(SesionCliente, String), String> {
    if !config.enviar_mails {
        return Ok((sesion, String::from("sin mails")));
    }

    let timeout = Duration::from_millis(config.timeout_mail_ms);
    let envio = NotificadorMailTcp::nuevo(config.direccion_mail.clone(), timeout);
    let cola = NotificadorMailEnCola::nuevo(
        Arc::new(envio),
        ConfiguracionColaMail {
            ruta_fallidos: format!("{PREFIJO_LOG_MAILS_FALLIDOS_NODO}{}.jsonl", config.id_nodo),
            ..ConfiguracionColaMail::default()
        },
    )?;
    let descripcion = format!(
        "mails en {} (timeout {} ms)",
        config.direccion_mail, config.timeout_mail_ms
    );
    Ok((sesion.con_notificador(Arc::new(cola)), descripcion))
}

/// Configura el registro de las compras para los reportes impositivos.
///
/// Las ventas y los pagos se anotan en `{dir_datos}/ventas_YYYY_MM_DD.jsonl` y
/// `{dir_datos}/pagos_YYYY_MM.jsonl`, el directorio que lee `reporte_batch`. Con `--sin-batch`
/// no se anota nada.
fn con_batch(sesion: SesionCliente, config: &ConfigRed) -> Result<(SesionCliente, String), String> {
    if !config.registrar_batch {
        return Ok((sesion, String::from("sin batch")));
    }

    let logger = LoggerBatch::nuevo(&config.dir_datos).map_err(|error| {
        format!(
            "No se pudo abrir el directorio de reportes '{}': {error}",
            config.dir_datos
        )
    })?;
    let registro = RegistroComprasBatch::nuevo(Arc::new(logger));
    let descripcion = format!("batch en {}", config.dir_datos);
    Ok((sesion.con_registro(Arc::new(registro)), descripcion))
}

/// Levanta el plano de control del cluster y después el puerto de clientes.
///
/// Orden: estado → actor → servidor de control → monitor de heartbeat → arranque del
/// actor → sesión vinculada a la copia publicada → listener de clientes. Hasta que
/// termine la primera elección, las peticiones reciben `NoSoyLider` sin dirección.
///
/// Los emisores `eventos` y `parada_monitor` se conservan en este frame mientras
/// corre el servidor de clientes: si se descartaran, el actor y el monitor terminarían.
fn iniciar_cluster(
    config: &ConfigRed,
    sesion: SesionCliente,
    motor_wal: Option<Arc<MotorConWal>>,
    descripcion_sesion: &str,
) -> Result<(), String> {
    let estado = EstadoCluster::nuevo(config.id_nodo, &config.nodos_cluster)?;
    let nodo_local = estado
        .miembros
        .get(&estado.id_propio)
        .cloned()
        .ok_or_else(|| format!("El nodo #{} no figura en la membresía", estado.id_propio))?;
    let direccion_control = nodo_local.direccion_cluster();
    let direccion_clientes = nodo_local.direccion_clientes();

    let descripcion = format!(
        "nodo #{} {:?}; control en {}; clientes en {}; {descripcion_sesion}",
        estado.id_propio, estado.rol, direccion_control, direccion_clientes
    );

    let id_propio = estado.id_propio;
    let miembros_sync = estado.miembros.clone();
    let miembros_gap = estado.miembros.clone();
    let estado_monitor = estado.clone();
    let (mut nodo, eventos) = NodoControl::sobre_tcp(estado);
    nodo = nodo.con_reeleccion_al_caer_miembro(true);
    let publicado = nodo.estado_publicado();
    let promoviendo = Arc::new(AtomicUsize::new(0));
    let cobrar_failover = config.cobrar;
    let dir_pagos_failover = config.direccion_pagos.clone();
    let timeout_cobro_failover = Duration::from_millis(config.timeout_cobro_ms);

    let ubicacion = UbicacionShard::desde_pares(&config.nodos_cluster, config.factor_replicacion);
    let ids_catalogo: Vec<u32> = config.eventos.iter().map(|ev| ev.id()).collect();
    let eventos_locales = ubicacion.eventos_del_nodo(id_propio, &ids_catalogo);

    let mut servidor_control = ServidorControl::nuevo(&direccion_control, eventos.clone())?;
    if let Some(motor_wal) = motor_wal {
        let motor_gap = Arc::clone(&motor_wal);
        let motor_failover = Arc::clone(&motor_wal);
        let motor_epoca = Arc::clone(&motor_wal);
        let eventos_locales_gap = eventos_locales.clone();
        let eventos_locales_control = eventos_locales.clone();
        let eventos_locales_sync = eventos_locales.clone();
        let contador_gap = sesion.contador_pedidos();
        let contador_sync = sesion.contador_pedidos();
        let publicado_gap = Arc::clone(&publicado);
        let ubicacion_gap = ubicacion.clone();
        let ubicacion_vista = ubicacion.clone();
        let catalogo_vista = ids_catalogo.clone();
        let eventos_locales_vista = eventos_locales.clone();
        let sincronizando_gap = Arc::new(AtomicBool::new(false));
        let disparador_gap: Arc<dyn Fn(u32) + Send + Sync> = Arc::new(move |evento_id| {
            if sincronizando_gap
                .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
                .is_err()
            {
                return;
            }
            let id_lider = {
                let estado = publicado_gap.read().unwrap_or_else(PoisonError::into_inner);
                let vivos = estado.ids_vivos();
                ubicacion_gap.lider(evento_id, &vivos).or(estado.lider)
            };
            let Some(id_lider) = id_lider else {
                sincronizando_gap.store(false, Ordering::Release);
                return;
            };
            if id_lider == id_propio {
                sincronizando_gap.store(false, Ordering::Release);
                return;
            }
            let Some(par_lider) = miembros_gap.get(&id_lider) else {
                sincronizando_gap.store(false, Ordering::Release);
                return;
            };
            let direccion_lider = par_lider.direccion_cluster();
            let aplicador_gap =
                AplicadorWalNodo::nuevo(Arc::clone(&motor_gap), Arc::clone(&contador_gap))
                    .con_eventos_locales(eventos_locales_gap.clone());
            let flag_fin = Arc::clone(&sincronizando_gap);
            thread::spawn(move || {
                let _ = catch_unwind(AssertUnwindSafe(|| {
                    let timeout = Duration::from_millis(TIMEOUT_REPLICACION_MS_DEFAULT);
                    match SincronizadorWal::sincronizar_con_lider(
                        &direccion_lider,
                        &aplicador_gap,
                        timeout,
                    ) {
                        Ok(n) if n > 0 => {
                            println!(
                                "[SYNC] Catch-up reactivo por gap evento #{evento_id} desde líder #{id_lider}: {n} registros aplicados"
                            );
                        }
                        Ok(_) => {}
                        Err(err) => {
                            eprintln!(
                                "[SYNC] Falló catch-up reactivo evento #{evento_id} con líder #{id_lider}: {err}"
                            );
                        }
                    }
                }));
                flag_fin.store(false, Ordering::Release);
            });
        });

        let aplicador_control: Arc<dyn AplicadorWal> = Arc::new(
            AplicadorWalNodo::nuevo(Arc::clone(&motor_wal), sesion.contador_pedidos())
                .con_eventos_locales(eventos_locales_control)
                .con_disparador_gap(disparador_gap),
        );
        // Aplicador sin disparador_gap para las rutinas de `SincronizadorWal` (evita recursión).
        let aplicador_sync: Arc<dyn AplicadorWal> = Arc::new(
            AplicadorWalNodo::nuevo(motor_wal, contador_sync)
                .con_eventos_locales(eventos_locales_sync),
        );
        let promoviendo_obs = Arc::clone(&promoviendo);
        servidor_control = servidor_control.con_aplicador_wal(aplicador_control);
        // La época es la ronda de la vista comprometida. La promoción no mira el rol
        // global: corre cuando este nodo pasa a liderar algún evento de la vista nueva.
        nodo = nodo.con_observador_vista(move |antes, ahora| {
            motor_epoca.actualizar_epoca(ahora.ronda);

            let nuevos = ubicacion_vista.liderazgo_recien_asumido(
                id_propio,
                &catalogo_vista,
                &antes.vivos,
                &ahora.vivos,
            );
            let aplicador_clon = Arc::clone(&aplicador_sync);
            let timeout = Duration::from_millis(TIMEOUT_REPLICACION_MS_DEFAULT);
            if !nuevos.is_empty() {
                promoviendo_obs.fetch_add(1, Ordering::AcqRel);
                let promoviendo_hilo = Arc::clone(&promoviendo_obs);
                let motor_hilo = Arc::clone(&motor_failover);
                let dir_pagos_hilo = dir_pagos_failover.clone();
                let mut ids_pares_shard = std::collections::BTreeSet::new();
                for &ev_id in &nuevos {
                    for par_id in ubicacion_vista.pares_replicacion(ev_id, id_propio) {
                        if ahora.vivos.contains(&par_id) {
                            ids_pares_shard.insert(par_id);
                        }
                    }
                }
                let direcciones_pares: Vec<String> = ids_pares_shard
                    .into_iter()
                    .filter_map(|id| miembros_sync.get(&id).map(|par| par.direccion_cluster()))
                    .collect();
                let aplicador_promo = Arc::clone(&aplicador_clon);
                thread::spawn(move || {
                    let _ = catch_unwind(AssertUnwindSafe(|| {
                        let n = SincronizadorWal::sincronizar_con_pares(
                            &direcciones_pares,
                            aplicador_promo.as_ref(),
                            timeout,
                        );
                        if n > 0 {
                            println!(
                                "[SYNC] Nodo #{id_propio} absorbió {n} registros al asumir shards nuevos"
                            );
                        }
                        for &ev_id in &nuevos {
                            let _ = motor_hilo.comprometer_pendientes_locales(ev_id);
                        }
                        if cobrar_failover {
                            let a_resolver: Vec<_> = motor_hilo
                                .huerfanas_activas()
                                .into_iter()
                                .filter(|huerfana| nuevos.contains(&huerfana.evento_id))
                                .collect();
                            if !a_resolver.is_empty() {
                                let pagos =
                                    GestorPagosTcp::nuevo(dir_pagos_hilo, timeout_cobro_failover);
                                let resumen = ResolutorHuerfanas::resolver_con_wal(
                                    &a_resolver,
                                    motor_hilo.as_ref(),
                                    motor_hilo.wal().as_ref(),
                                    &pagos,
                                );
                                if !resumen.confirmadas.is_empty() || !resumen.liberadas.is_empty()
                                {
                                    println!(
                                        "[FAILOVER] Huérfanas resueltas por nodo #{id_propio}: {} confirmada(s), {} liberada(s), {} pendiente(s)",
                                        resumen.confirmadas.len(),
                                        resumen.liberadas.len(),
                                        resumen.pendientes.len()
                                    );
                                }
                            }
                        }
                    }));
                    promoviendo_hilo.fetch_sub(1, Ordering::AcqRel);
                });
            }

            // Catch-up de seguidores para los shards locales liderados por otros nodos
            // (incluso si este nodo es el líder global del anillo, puede ser seguidor de otros shards).
            let mut lideres_remotos = std::collections::BTreeSet::new();
            for &ev_id in &eventos_locales_vista {
                if let Some(lider_id) = ubicacion_vista.lider(ev_id, &ahora.vivos) {
                    if lider_id != id_propio {
                        lideres_remotos.insert(lider_id);
                    }
                }
            }
            let direcciones_lideres: Vec<String> = lideres_remotos
                .into_iter()
                .filter_map(|id| miembros_sync.get(&id).map(|par| par.direccion_cluster()))
                .collect();
            if !direcciones_lideres.is_empty() {
                thread::spawn(move || {
                    let _ = catch_unwind(AssertUnwindSafe(|| {
                        let n = SincronizadorWal::sincronizar_con_pares(
                            &direcciones_lideres,
                            aplicador_clon.as_ref(),
                            timeout,
                        );
                        if n > 0 {
                            println!(
                                "[SYNC] Catch-up de shards completado en nodo #{id_propio}: {n} registros aplicados"
                            );
                        }
                    }));
                });
            }
        });
    }

    println!("[CONTROL] escuchando en {direccion_control}");
    thread::spawn(move || servidor_control.servir());

    let (monitor, parada_monitor) = MonitorHeartbeat::nuevo(&estado_monitor, eventos.clone());
    monitor.iniciar();
    nodo.iniciar();

    let sesion = Arc::new(
        sesion
            .con_cluster(publicado)
            .con_promoviendo(promoviendo)
            .con_sharding(ubicacion, &config.eventos),
    );
    let resultado = servir_clientes(sesion, direccion_clientes, descripcion);
    drop(parada_monitor);
    drop(eventos);
    resultado
}

/// Inicia el runtime Tokio y el servidor asíncrono de tareas por conexión, con apagado
/// ordenado ante `SIGINT` (`Ctrl+C`) y `SIGTERM`.
fn servir_clientes(
    sesion: Arc<SesionCliente>,
    direccion: String,
    descripcion: String,
) -> Result<(), String> {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_io()
        .enable_time()
        .build()
        .map_err(|error| format!("No se pudo crear el runtime Tokio: {error}"))?;

    runtime.block_on(async move {
        let servidor = Arc::new(ServidorTcpAsync::nuevo(&direccion, sesion).await?);
        let servidor_senales = Arc::clone(&servidor);
        tokio::spawn(async move {
            esperar_senal_apagado().await;
            println!("[NODO BACKEND] Señal de apagado recibida; cerrando limpiamente...");
            servidor_senales.detener();
        });
        println!("[NODO BACKEND] {descripcion} | escuchando en {direccion}");
        servidor
            .servir()
            .await
            .map_err(|error| format!("El servidor async finalizó con error: {error}"))
    })
}

/// Espera una señal del sistema operativo (`SIGINT` o `SIGTERM` en Unix) para apagar el nodo.
async fn esperar_senal_apagado() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{signal, SignalKind};
        if let Ok(mut sigterm) = signal(SignalKind::terminate()) {
            tokio::select! {
                _ = tokio::signal::ctrl_c() => {}
                _ = sigterm.recv() => {}
            }
            return;
        }
    }
    let _ = tokio::signal::ctrl_c().await;
}
