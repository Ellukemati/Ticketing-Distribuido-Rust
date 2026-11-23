//! Punto de entrada del nodo backend de venta y validación de tickets.

use std::env;
use std::sync::Arc;
use std::thread;
use std::time::Duration;
use tp_besteffort::cluster::{
    AplicadorWal, EstadoCluster, MonitorHeartbeat, NodoControl, ReplicadorCluster, RolNodo,
    ServidorControl, SincronizadorWal,
};
use tp_besteffort::compra::{
    ConfiguracionColaMail, GestorPagosTcp, NotificadorMailEnCola, NotificadorMailTcp,
};
use tp_besteffort::concurrencia::MotorMutex;
use tp_besteffort::constantes::{
    EVENTO_DEFAULT_ASIENTOS_POR_FILA, EVENTO_DEFAULT_FILAS, EVENTO_DEFAULT_ID,
    EVENTO_DEFAULT_NOMBRE, HOST_LOCAL_ESCUCHA, PREFIJO_LOG_MAILS_FALLIDOS_NODO,
    TIMEOUT_REPLICACION_MS_DEFAULT,
};
use tp_besteffort::dominio::{Evento, MotorReserva, PedidoId};
use tp_besteffort::persistencia::{
    GestorWal, LoggerBatch, MotorConWal, RegistroComprasBatch, ReplicadorWal,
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

/// Eventos que ofrece el nodo al arrancar.
fn catalogo_eventos() -> Result<Vec<Evento>, String> {
    let evento = Evento::nuevo(
        EVENTO_DEFAULT_ID,
        EVENTO_DEFAULT_NOMBRE,
        EVENTO_DEFAULT_FILAS,
        EVENTO_DEFAULT_ASIENTOS_POR_FILA,
    )
    .map_err(|error| error.to_string())?;
    Ok(vec![evento])
}

/// Resultado de armar el motor del nodo al arrancar: motor, referencia WAL opcional,
/// último pedido usado y descripción para consola.
type MotorInicial = (
    Arc<dyn MotorReserva>,
    Option<Arc<MotorConWal>>,
    PedidoId,
    String,
);

/// Arma el motor de reservas del nodo y devuelve también el `MotorConWal` (si está activo),
/// el último pedido ya usado y una descripción del arranque.
///
/// Con WAL (lo normal), el estado se recupera de `{dir_datos}/nodo_{id}/` y cada operación se
/// escribe en disco (y se replica con quórum de mayoría si hay cluster) antes de confirmarse.
/// Con `--sin-wal` el estado vive solo en memoria.
fn crear_motor(config: &ConfigRed) -> Result<MotorInicial, String> {
    let eventos = catalogo_eventos()?;
    if !config.usar_wal {
        let motor: Arc<dyn MotorReserva> = Arc::new(MotorMutex::nuevo(eventos));
        return Ok((motor, None, 0, String::from("sin WAL")));
    }

    let wal = GestorWal::para_nodo(&config.dir_datos, config.id_nodo)
        .map_err(|error| format!("No se pudo abrir el WAL en '{}': {error}", config.dir_datos))?;
    let directorio = wal.directorio().display().to_string();

    let (replicador, desc_quorum): (Option<Arc<dyn ReplicadorWal>>, String) =
        if config.nodos_cluster.is_empty() {
            (None, String::new())
        } else {
            let rep = ReplicadorCluster::desde_nodos(config.id_nodo, &config.nodos_cluster);
            let acks = rep.acks_requeridos();
            (Some(Arc::new(rep)), format!(", quórum {acks} ACK(s)"))
        };

    let recuperado = MotorRecuperado::desde_wal_con_replicador(Arc::new(wal), eventos, replicador)?;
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
fn crear_sesion(
    config: &ConfigRed,
) -> Result<(SesionCliente, Option<Arc<MotorConWal>>, String), String> {
    let (motor, motor_wal, ultimo_pedido, wal) = crear_motor(config)?;
    let sesion = SesionCliente::nuevo(motor).con_ultimo_pedido(ultimo_pedido);
    let (sesion, cobros) = con_cobros(sesion, config);
    let (sesion, mails) = con_mails(sesion, config)?;
    let (sesion, batch) = con_batch(sesion, config)?;
    let (sesion, traza) = con_traza(sesion, config);
    Ok((
        sesion,
        motor_wal,
        format!("{wal}; {cobros}; {mails}; {batch}; {traza}"),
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
    let estado_monitor = estado.clone();
    let (mut nodo, eventos) = NodoControl::sobre_tcp(estado);
    let publicado = nodo.estado_publicado();

    let mut servidor_control = ServidorControl::nuevo(&direccion_control, eventos.clone())?;
    if let Some(motor_wal) = motor_wal {
        let wal_seq = Arc::clone(motor_wal.wal());
        let aplicador: Arc<dyn AplicadorWal> = Arc::new(AplicadorWalNodo::nuevo(
            motor_wal,
            sesion.contador_pedidos(),
        ));
        servidor_control = servidor_control.con_aplicador_wal(Arc::clone(&aplicador));
        nodo = nodo
            .con_proveedor_seq(Arc::new(move || wal_seq.total_seq()))
            .con_observador_lider(move |lider_id, rol| {
                let aplicador_clon = Arc::clone(&aplicador);
                let timeout = Duration::from_millis(TIMEOUT_REPLICACION_MS_DEFAULT);
                if rol == RolNodo::Lider {
                    let direcciones_pares: Vec<String> = miembros_sync
                        .values()
                        .filter(|par| par.id != id_propio)
                        .map(|par| par.direccion_cluster())
                        .collect();
                    thread::spawn(move || {
                        let n = SincronizadorWal::sincronizar_con_pares(
                            &direcciones_pares,
                            aplicador_clon.as_ref(),
                            timeout,
                        );
                        if n > 0 {
                            println!(
                                "[SYNC] Nuevo líder #{id_propio} absorbió {n} registros faltantes de los pares"
                            );
                        }
                    });
                    return;
                }
                let Some(id_lider) = lider_id else {
                    return;
                };
                let Some(par_lider) = miembros_sync.get(&id_lider) else {
                    return;
                };
                let direccion_lider = par_lider.direccion_cluster();
                thread::spawn(move || {
                    match SincronizadorWal::sincronizar_con_lider(
                        &direccion_lider,
                        aplicador_clon.as_ref(),
                        timeout,
                    ) {
                        Ok(n) if n > 0 => {
                            println!("[SYNC] Catch-up completado desde líder #{id_lider}: {n} registros aplicados");
                        }
                        Ok(_) => {}
                        Err(err) => {
                            eprintln!("[SYNC] No se pudo sincronizar con líder #{id_lider}: {err}");
                        }
                    }
                });
            });
    }

    println!("[CONTROL] escuchando en {direccion_control}");
    thread::spawn(move || servidor_control.servir());

    let (monitor, parada_monitor) = MonitorHeartbeat::nuevo(&estado_monitor, eventos.clone());
    monitor.iniciar();
    nodo.iniciar();

    let sesion = Arc::new(sesion.con_cluster(publicado));
    let resultado = servir_clientes(sesion, direccion_clientes, descripcion);
    drop(parada_monitor);
    drop(eventos);
    resultado
}

/// Inicia el runtime Tokio y el servidor asíncrono de tareas por conexión.
fn servir_clientes(
    sesion: Arc<SesionCliente>,
    direccion: String,
    descripcion: String,
) -> Result<(), String> {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_io()
        .build()
        .map_err(|error| format!("No se pudo crear el runtime Tokio: {error}"))?;

    runtime.block_on(async move {
        let servidor = ServidorTcpAsync::nuevo(&direccion, sesion).await?;
        println!("[NODO BACKEND] {descripcion} | escuchando en {direccion}");
        servidor
            .servir()
            .await
            .map_err(|error| format!("El servidor async finalizó con error: {error}"))
    })
}
