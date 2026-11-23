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
use tp_besteffort::dominio::{Evento, MotorReserva};
use tp_besteffort::red::{ConfigRed, ServidorTcpAsync, SesionCliente};

/// Inicia el nodo backend: con cluster, el plano de control y el puerto de clientes;
/// sin cluster, solo el puerto de clientes como instancia única.
fn main() -> Result<(), String> {
    let argumentos: Vec<String> = env::args().collect();
    let config = ConfigRed::desde_argumentos(&argumentos)?;
    let motor = crear_motor()?;

    if config.nodos_cluster.is_empty() {
        let (sesion, cobros) = con_cobros(SesionCliente::nuevo(motor), &config);
        let (sesion, mails) = con_mails(sesion, &config)?;
        let direccion = format!("{}:{}", HOST_LOCAL_ESCUCHA, config.puerto_clientes);
        let descripcion = format!("instancia única; {cobros}; {mails}");
        return servir_clientes(Arc::new(sesion), direccion, descripcion);
    }

    iniciar_cluster(config, motor)
}

/// Crea el motor de reservas con el evento por defecto.
fn crear_motor() -> Result<Arc<dyn MotorReserva>, String> {
    let evento = Evento::nuevo(
        EVENTO_DEFAULT_ID,
        EVENTO_DEFAULT_NOMBRE,
        EVENTO_DEFAULT_FILAS,
        EVENTO_DEFAULT_ASIENTOS_POR_FILA,
    )
    .map_err(|error| error.to_string())?;
    Ok(Arc::new(MotorMutex::nuevo(vec![evento])))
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

/// Levanta el plano de control del cluster y después el puerto de clientes.
///
/// Orden: estado → actor → servidor de control → monitor de heartbeat → arranque del
/// actor → sesión vinculada a la copia publicada → listener de clientes. Hasta que
/// termine la primera elección, las peticiones reciben `NoSoyLider` sin dirección.
///
/// Los emisores `eventos` y `parada_monitor` se conservan en este frame mientras
/// corre el servidor de clientes: si se descartaran, el actor y el monitor terminarían.
fn iniciar_cluster(config: ConfigRed, motor: Arc<dyn MotorReserva>) -> Result<(), String> {
    let estado = EstadoCluster::nuevo(config.id_nodo, &config.nodos_cluster)?;
    let nodo_local = estado
        .miembros
        .get(&estado.id_propio)
        .cloned()
        .ok_or_else(|| format!("El nodo #{} no figura en la membresía", estado.id_propio))?;
    let direccion_control = nodo_local.direccion_cluster();
    let direccion_clientes = nodo_local.direccion_clientes();

    let (sesion, cobros) = con_cobros(SesionCliente::nuevo(motor), &config);
    let (sesion, mails) = con_mails(sesion, &config)?;
    let descripcion = format!(
        "nodo #{} {:?}; control en {}; clientes en {}; {cobros}; {mails}",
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
