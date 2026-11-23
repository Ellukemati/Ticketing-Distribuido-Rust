//! Punto de entrada del nodo backend de venta y validación de tickets.

use std::env;
use std::sync::Arc;
use std::thread;
use std::time::Duration;
use tp_besteffort::cluster::{EstadoCluster, MonitorHeartbeat, NodoControl, ServidorControl};
use tp_besteffort::compra::{
    ConfiguracionColaMail, GestorPagosTcp, NotificadorMailEnCola, NotificadorMailTcp,
};
use tp_besteffort::concurrencia::MotorMutex;
use tp_besteffort::constantes::{
    EVENTO_DEFAULT_ASIENTOS_POR_FILA, EVENTO_DEFAULT_FILAS, EVENTO_DEFAULT_ID,
    EVENTO_DEFAULT_NOMBRE, HOST_LOCAL_ESCUCHA, PREFIJO_LOG_MAILS_FALLIDOS_NODO,
};
use tp_besteffort::dominio::{Evento, MotorReserva, PedidoId};
use tp_besteffort::persistencia::{GestorWal, LoggerBatch, RegistroComprasBatch};
use tp_besteffort::red::{
    ConfigRed, MotorRecuperado, ServidorTcpAsync, SesionCliente, TrazaPeticiones,
};

/// Inicia el nodo backend: con cluster, el plano de control y el puerto de clientes;
/// sin cluster, solo el puerto de clientes como instancia única.
fn main() -> Result<(), String> {
    let argumentos: Vec<String> = env::args().collect();
    let config = ConfigRed::desde_argumentos(&argumentos)?;
    let (sesion, descripcion) = crear_sesion(&config)?;

    if config.nodos_cluster.is_empty() {
        let direccion = format!("{}:{}", HOST_LOCAL_ESCUCHA, config.puerto_clientes);
        let descripcion = format!("instancia única; {descripcion}");
        return servir_clientes(Arc::new(sesion), direccion, descripcion);
    }

    iniciar_cluster(&config, sesion, &descripcion)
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

/// Arma el motor de reservas del nodo y devuelve también el último pedido ya usado y una
/// descripción del arranque.
///
/// Con WAL (lo normal), el estado se recupera de `{dir_datos}/nodo_{id}/` y cada operación se
/// escribe en disco antes de confirmarse. Con `--sin-wal` el estado vive solo en memoria.
fn crear_motor(config: &ConfigRed) -> Result<(Arc<dyn MotorReserva>, PedidoId, String), String> {
    let eventos = catalogo_eventos()?;
    if !config.usar_wal {
        let motor: Arc<dyn MotorReserva> = Arc::new(MotorMutex::nuevo(eventos));
        return Ok((motor, 0, String::from("sin WAL")));
    }

    let wal = GestorWal::para_nodo(&config.dir_datos, config.id_nodo)
        .map_err(|error| format!("No se pudo abrir el WAL en '{}': {error}", config.dir_datos))?;
    let directorio = wal.directorio().display().to_string();
    let recuperado = MotorRecuperado::desde_wal(Arc::new(wal), eventos)?;
    let descripcion = format!(
        "WAL en {directorio} ({} registros recuperados, {} reservas en vuelo)",
        recuperado.registros_aplicados,
        recuperado.huerfanas.len()
    );
    Ok((recuperado.motor, recuperado.ultimo_pedido, descripcion))
}

/// Construye la sesión del nodo con su motor, sus cobros, sus avisos por mail y su registro
/// para los reportes, y devuelve la descripción de cómo quedó, para el arranque.
///
/// Con `--sin-pagos` las compras no se cobran y se confirman en el acto. Con `--sin-mail`
/// las compras confirmadas no mandan ningún mail. Con `--sin-batch` no se anotan para los
/// reportes impositivos.
fn crear_sesion(config: &ConfigRed) -> Result<(SesionCliente, String), String> {
    let (motor, ultimo_pedido, wal) = crear_motor(config)?;
    let sesion = SesionCliente::nuevo(motor).con_ultimo_pedido(ultimo_pedido);
    let (sesion, cobros) = con_cobros(sesion, config);
    let (sesion, mails) = con_mails(sesion, config)?;
    let (sesion, batch) = con_batch(sesion, config)?;
    let (sesion, traza) = con_traza(sesion, config);
    Ok((
        sesion,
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

    let estado_monitor = estado.clone();
    let (nodo, eventos) = NodoControl::sobre_tcp(estado);
    let publicado = nodo.estado_publicado();

    let servidor_control = ServidorControl::nuevo(&direccion_control, eventos.clone())?;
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
