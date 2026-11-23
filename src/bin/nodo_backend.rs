//! Punto de entrada del nodo backend de venta y validación de tickets.

use std::env;
use std::sync::Arc;
use std::thread;
use std::time::Duration;
use tp_besteffort::cluster::{EstadoCluster, MonitorHeartbeat, NodoControl, ServidorControl};
use tp_besteffort::compra::GestorPagosTcp;
use tp_besteffort::concurrencia::MotorMutex;
use tp_besteffort::constantes::{
    EVENTO_DEFAULT_ASIENTOS_POR_FILA, EVENTO_DEFAULT_FILAS, EVENTO_DEFAULT_ID,
    EVENTO_DEFAULT_NOMBRE, HOST_LOCAL_ESCUCHA,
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
        let sesion = Arc::new(configurar_pagos(SesionCliente::nuevo(motor), &config));
        let direccion = format!("{}:{}", HOST_LOCAL_ESCUCHA, config.puerto_clientes);
        let descripcion = if config.cobrar {
            format!(
                "instancia única; cobros en {} (timeout {} ms)",
                config.direccion_pagos, config.timeout_cobro_ms
            )
        } else {
            String::from("instancia única; sin cobros")
        };
        return servir_clientes(sesion, direccion, descripcion);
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

/// Configura el cobro de la sesión según `--sin-pagos` y la dirección del mock de pagos.
fn configurar_pagos(sesion: SesionCliente, config: &ConfigRed) -> SesionCliente {
    if !config.cobrar {
        return sesion;
    }
    let timeout = Duration::from_millis(config.timeout_cobro_ms);
    let pagos = GestorPagosTcp::nuevo(config.direccion_pagos.clone(), timeout);
    sesion.con_pagos(Arc::new(pagos))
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
    let mut descripcion = format!(
        "nodo #{} {:?}; control en {}; clientes en {}",
        estado.id_propio, estado.rol, direccion_control, direccion_clientes
    );
    if config.cobrar {
        descripcion.push_str(&format!(
            "; cobros en {} (timeout {} ms)",
            config.direccion_pagos, config.timeout_cobro_ms
        ));
    } else {
        descripcion.push_str("; sin cobros");
    }

    let estado_monitor = estado.clone();
    let (nodo, eventos) = NodoControl::sobre_tcp(estado);
    let publicado = nodo.estado_publicado();

    let servidor_control = ServidorControl::nuevo(&direccion_control, eventos.clone())?;
    println!("[CONTROL] escuchando en {direccion_control}");
    thread::spawn(move || servidor_control.servir());

    let (monitor, parada_monitor) = MonitorHeartbeat::nuevo(&estado_monitor, eventos.clone());
    monitor.iniciar();
    nodo.iniciar();

    let sesion =
        Arc::new(configurar_pagos(SesionCliente::nuevo(motor), &config).con_cluster(publicado));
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
