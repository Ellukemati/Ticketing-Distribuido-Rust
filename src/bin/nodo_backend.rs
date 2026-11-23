//! Punto de entrada del nodo backend de venta y validación de tickets.

use std::env;
use std::sync::{Arc, RwLock};
use std::time::Duration;
use tp_besteffort::cluster::EstadoCluster;
use tp_besteffort::compra::{
    ConfiguracionColaMail, GestorPagosTcp, NotificadorMailEnCola, NotificadorMailTcp,
};
use tp_besteffort::concurrencia::MotorMutex;
use tp_besteffort::constantes::{
    EVENTO_DEFAULT_ASIENTOS_POR_FILA, EVENTO_DEFAULT_FILAS, EVENTO_DEFAULT_ID,
    EVENTO_DEFAULT_NOMBRE, HOST_LOCAL_ESCUCHA, PREFIJO_LOG_MAILS_FALLIDOS_NODO,
};
use tp_besteffort::dominio::{Evento, MotorReserva};
use tp_besteffort::red::{
    ConfigRed, ModoServidor, ServidorTcpAsync, ServidorTcpPool, SesionCliente,
};

/// Inicia el nodo backend en modo Pool bloqueante o Tokio asíncrono.
fn main() -> Result<(), String> {
    let argumentos: Vec<String> = env::args().collect();
    let config = ConfigRed::desde_argumentos(&argumentos)?;
    let (sesion, descripcion_cluster) = crear_sesion(&config)?;
    let direccion = direccion_escucha(&config);

    match config.modo {
        ModoServidor::Pool => iniciar_pool(&config, sesion, &direccion, &descripcion_cluster),
        ModoServidor::Async => iniciar_async(&config, sesion, &direccion, &descripcion_cluster),
    }
}

/// Construye la sesión del nodo con sus cobros y sus avisos por mail.
///
/// Con `--sin-pagos` las compras no se cobran y se confirman en el acto. Con `--sin-mail`
/// las compras confirmadas no mandan ningún mail.
fn crear_sesion(config: &ConfigRed) -> Result<(Arc<SesionCliente>, String), String> {
    let (sesion, cluster) = crear_sesion_base(config)?;
    let (sesion, cobros) = con_cobros(sesion, config);
    let (sesion, mails) = con_mails(sesion, config)?;
    Ok((Arc::new(sesion), format!("{cluster}; {cobros}; {mails}")))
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

/// Construye una sesión de instancia única o una sesión vinculada a un cluster estático.
fn crear_sesion_base(config: &ConfigRed) -> Result<(SesionCliente, String), String> {
    let evento = Evento::nuevo(
        EVENTO_DEFAULT_ID,
        EVENTO_DEFAULT_NOMBRE,
        EVENTO_DEFAULT_FILAS,
        EVENTO_DEFAULT_ASIENTOS_POR_FILA,
    )
    .map_err(|error| error.to_string())?;
    let motor: Arc<dyn MotorReserva> = Arc::new(MotorMutex::nuevo(vec![evento]));

    if config.nodos_cluster.is_empty() {
        return Ok((SesionCliente::nuevo(motor), String::from("instancia única")));
    }

    let estado = EstadoCluster::nuevo_estatico(config.id_nodo, &config.nodos_cluster)?;
    let descripcion = format!(
        "nodo #{} {:?}; líder #{} en {}",
        estado.id_propio,
        estado.rol,
        estado.lider.id,
        estado.lider.direccion_clientes()
    );
    let sesion = SesionCliente::con_cluster(motor, Arc::new(RwLock::new(estado)));

    Ok((sesion, descripcion))
}

/// Determina la dirección de escucha del nodo local a partir de la configuración.
fn direccion_escucha(config: &ConfigRed) -> String {
    config
        .nodos_cluster
        .iter()
        .find(|nodo| nodo.id == config.id_nodo)
        .map(|nodo| nodo.direccion_clientes())
        .unwrap_or_else(|| format!("{}:{}", HOST_LOCAL_ESCUCHA, config.puerto_clientes))
}

/// Inicia el servidor bloqueante basado en un ThreadPool fijo de workers.
fn iniciar_pool(
    config: &ConfigRed,
    sesion: Arc<SesionCliente>,
    direccion: &str,
    descripcion_cluster: &str,
) -> Result<(), String> {
    let servidor = ServidorTcpPool::nuevo(direccion, config.capacidad_thread_pool, sesion)?;
    println!(
        "[NODO BACKEND] {} | modo pool | {} workers | escuchando en {}",
        descripcion_cluster, config.capacidad_thread_pool, direccion
    );
    servidor
        .servir()
        .map_err(|error| format!("El servidor Pool finalizó con error: {error}"))
}

/// Inicia el runtime Tokio y el servidor asíncrono de tareas por conexión.
fn iniciar_async(
    _config: &ConfigRed,
    sesion: Arc<SesionCliente>,
    direccion: &str,
    descripcion_cluster: &str,
) -> Result<(), String> {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_io()
        .build()
        .map_err(|error| format!("No se pudo crear el runtime Tokio: {error}"))?;
    let direccion = String::from(direccion);
    let descripcion_cluster = String::from(descripcion_cluster);

    runtime.block_on(async move {
        let servidor = ServidorTcpAsync::nuevo(&direccion, sesion).await?;
        println!(
            "[NODO BACKEND] {} | modo async | escuchando en {}",
            descripcion_cluster, direccion
        );
        servidor
            .servir()
            .await
            .map_err(|error| format!("El servidor async finalizó con error: {error}"))
    })
}
