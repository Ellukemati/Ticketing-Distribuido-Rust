//! Cliente de carga: muchos clientes que actúan a la vez contra un nodo backend.

use crate::constantes::{
    EVENTO_DEFAULT_ASIENTOS_POR_FILA, EVENTO_DEFAULT_FILAS, MAX_HILOS_CLIENTE_CARGA,
};
use crate::protocolo::{
    IngresoRequestJson, ReservarRequestJson, RespuestaServidor, SolicitudCliente,
};
use crate::red::escenario_carga::EscenarioCarga;
use crate::red::pedido_al_lider::pedir_al_lider;
use crate::red::resultado_carga::ResultadoCarga;
use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, PoisonError};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

/// Dispara `clientes` clientes a la vez, cada uno en su hilo y con su propia conexión, y cuenta
/// qué les respondió el sistema.
///
/// Todos esperan en una barrera y salen juntos, para que compitan de verdad. Cada cliente
/// sigue la redirección al líder si el nodo al que apunta no lo es. La última dirección
/// que respondió queda cacheada por `evento_id`: los clientes siguientes de la misma
/// ráfaga, y una ráfaga posterior sobre otro evento, arrancan directo en ese líder.
/// Si el líder cacheado no contesta, el pedido reintenta contra la dirección configurada.
/// Un clon del cliente comparte la misma caché.
#[derive(Debug, Clone)]
pub struct ClienteCarga {
    /// Dirección `host:puerto` del nodo al que se conectan los clientes.
    pub direccion: String,
    /// Cantidad de clientes simultáneos.
    pub clientes: usize,
    /// Evento sobre el que actúan.
    pub evento_id: u32,
    /// Asientos que pelean todos los clientes en [`EscenarioCarga::MismaEntrada`].
    pub asientos: Vec<u32>,
    /// Ticket que presentan todos los molinetes en [`EscenarioCarga::TicketRepetido`].
    pub ticket_id: String,
    /// Primer asiento en [`EscenarioCarga::ComprasDistintas`]: el cliente `i` compra el
    /// asiento `asiento_inicial + i`.
    pub asiento_inicial: u32,
    /// Cantidad de asientos del evento (1..=capacidad) para [`EscenarioCarga::ComprasAleatorias`].
    pub capacidad: u32,
    /// Semilla del generador de asientos aleatorios (0 = usar el reloj al ejecutar).
    pub semilla: u64,
    /// Correo fijo de cada compra. Si es `None` y [`email_aleatorio`](Self::email_aleatorio)
    /// es falso, la compra no pide envío de mail.
    pub email: Option<String>,
    /// Si es verdadero, cada compra usa un correo distinto para que el servicio de mail
    /// registre un envío por cliente.
    pub email_aleatorio: bool,
    /// Tiempo máximo que espera cada cliente cada paso de su pedido.
    pub timeout: Duration,
    /// Última dirección de líder que respondió, por `evento_id`.
    ///
    /// El `Mutex` se toma solo para leer o guardar una dirección, nunca durante el
    /// viaje TCP. Así dos hilos no se bloquean entre sí mientras esperan al nodo.
    cache_lideres: Arc<Mutex<HashMap<u32, String>>>,
}

impl ClienteCarga {
    /// Crea un cliente de carga con `clientes` clientes contra el nodo en `direccion`.
    ///
    /// Por defecto actúan sobre el evento 1: los asientos 1, 2 y 3 en
    /// [`EscenarioCarga::MismaEntrada`], el ticket `EV1-S1-P1` en
    /// [`EscenarioCarga::TicketRepetido`], desde el asiento 1 en
    /// [`EscenarioCarga::ComprasDistintas`] y con la capacidad del evento default en
    /// [`EscenarioCarga::ComprasAleatorias`]. No envían mail, salvo que se indique
    /// [`email`](Self::email) o [`email_aleatorio`](Self::email_aleatorio).
    pub fn nuevo(direccion: impl Into<String>, clientes: usize) -> Self {
        Self {
            direccion: direccion.into(),
            clientes,
            evento_id: 1,
            asientos: vec![1, 2, 3],
            ticket_id: String::from("EV1-S1-P1"),
            asiento_inicial: 1,
            capacidad: EVENTO_DEFAULT_FILAS
                .saturating_mul(EVENTO_DEFAULT_ASIENTOS_POR_FILA)
                .max(1),
            semilla: 0,
            email: None,
            email_aleatorio: false,
            timeout: Duration::from_secs(30),
            cache_lideres: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    /// Corre el escenario con todos los clientes a la vez y resume el resultado.
    ///
    /// Falla solo si la configuración no es válida. Los problemas de un cliente (conexión
    /// caída, timeout) no cortan la prueba: se cuentan como errores en el resultado.
    pub fn ejecutar(&self, escenario: EscenarioCarga) -> Result<ResultadoCarga, String> {
        if self.clientes == 0 {
            return Err(String::from("clientes debe ser al menos 1"));
        }
        if escenario == EscenarioCarga::MismaEntrada && self.asientos.is_empty() {
            return Err(String::from("hay que indicar al menos un asiento"));
        }
        if escenario == EscenarioCarga::ComprasAleatorias && self.capacidad == 0 {
            return Err(String::from("capacidad debe ser al menos 1"));
        }

        let semilla = if self.semilla == 0 {
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map(|d| d.as_nanos() as u64)
                .unwrap_or(1)
        } else {
            self.semilla
        };

        // Pool acotado de hilos (hasta `MAX_HILOS_CLIENTE_CARGA`) sincronizados con
        // `(Mutex<Option<bool>>, Condvar)`: despacha miles de clientes sin agotar `RLIMIT_NPROC`
        // ni bloquear en `Barrier` si el SO rechaza crear un hilo.
        let cantidad_hilos = self.clientes.min(MAX_HILOS_CLIENTE_CARGA);
        let compuerta = (Mutex::new(None::<bool>), Condvar::new());
        let siguiente = AtomicUsize::new(0);
        type SalidaCliente = (Result<bool, String>, Duration);
        let salidas: Result<Vec<SalidaCliente>, String> = thread::scope(|s| {
            let mut hilos = Vec::with_capacity(cantidad_hilos);
            for numero_hilo in 0..cantidad_hilos {
                let compuerta = &compuerta;
                let siguiente = &siguiente;
                let spawned = thread::Builder::new().spawn_scoped(s, move || {
                    let (lock, cvar) = compuerta;
                    let mut estado = lock.lock().unwrap_or_else(PoisonError::into_inner);
                    while estado.is_none() {
                        estado = cvar.wait(estado).unwrap_or_else(PoisonError::into_inner);
                    }
                    let ejecutar = *estado == Some(true);
                    drop(estado);
                    if !ejecutar {
                        return Vec::new();
                    }
                    let mut locales = Vec::new();
                    loop {
                        let indice = siguiente.fetch_add(1, Ordering::Relaxed);
                        if indice >= self.clientes {
                            break;
                        }
                        let inicio = Instant::now();
                        let resultado = self.un_cliente(escenario, indice, semilla);
                        locales.push((resultado, inicio.elapsed()));
                    }
                    locales
                });
                match spawned {
                    Ok(hilo) => hilos.push(hilo),
                    Err(error) => {
                        let (lock, cvar) = &compuerta;
                        *lock.lock().unwrap_or_else(PoisonError::into_inner) = Some(false);
                        cvar.notify_all();
                        for hilo in hilos {
                            let _ = hilo.join();
                        }
                        return Err(format!(
                            "No se pudo crear el hilo worker #{numero_hilo} (probá con menos clientes): {error}"
                        ));
                    }
                }
            }

            let (lock, cvar) = &compuerta;
            *lock.lock().unwrap_or_else(PoisonError::into_inner) = Some(true);
            cvar.notify_all();

            let mut todas = Vec::with_capacity(self.clientes);
            for hilo in hilos {
                match hilo.join() {
                    Ok(locales) => todas.extend(locales),
                    Err(_) => todas.push((
                        Err(String::from("un cliente entró en pánico")),
                        Duration::ZERO,
                    )),
                }
            }
            Ok(todas)
        });

        Ok(self.resumir(escenario, &salidas?))
    }

    /// Arma una reserva del evento, con correo si este cliente lo tiene configurado.
    fn reserva(&self, asientos: Vec<u32>, cliente_id: u32) -> SolicitudCliente {
        let mut pedido = ReservarRequestJson::nuevo(self.evento_id, asientos, cliente_id);
        if let Some(email) = self.email_de_cliente(cliente_id) {
            pedido = pedido.con_email(email);
        }
        SolicitudCliente::ReservarAsientos(pedido)
    }

    /// Correo de la compra del cliente `cliente_id`, o `None` si no hay que mandar mail.
    ///
    /// Con [`email_aleatorio`](Self::email_aleatorio) cada cliente recibe una dirección
    /// distinta. El id del cliente va en el local-part para que dos hilos que saquen el
    /// mismo instante no compartan correo.
    fn email_de_cliente(&self, cliente_id: u32) -> Option<String> {
        if self.email_aleatorio {
            let azar = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map(|desde_epoca| desde_epoca.as_nanos())
                .unwrap_or(0);
            return Some(format!("carga-{cliente_id}-{azar:x}@fi.uba.ar"));
        }
        self.email.clone()
    }

    /// Asiento en `1..=capacidad` elegido de forma pseudoaleatoria para el cliente `indice`.
    fn asiento_aleatorio(&self, indice: usize, semilla: u64) -> u32 {
        let capacidad = u64::from(self.capacidad.max(1));
        let mut x = semilla
            .wrapping_mul(0x9E37_79B9_7F4A_7C15)
            .wrapping_add(indice as u64 + 1);
        x ^= x >> 33;
        x = x.wrapping_mul(0xff51_afd7_ed55_8ccd);
        x ^= x >> 33;
        ((x % capacidad) as u32) + 1
    }

    /// Lo que hace el cliente número `indice`: `Ok(true)` si lo logró, `Ok(false)` si el
    /// sistema lo rechazó y `Err` si no obtuvo una respuesta válida.
    fn un_cliente(
        &self,
        escenario: EscenarioCarga,
        indice: usize,
        semilla: u64,
    ) -> Result<bool, String> {
        let numero = u32::try_from(indice).map_err(|_| String::from("demasiados clientes"))? + 1;
        let solicitud = match escenario {
            EscenarioCarga::MismaEntrada => self.reserva(self.asientos.clone(), numero),
            EscenarioCarga::ComprasDistintas => self.reserva(
                vec![self.asiento_inicial.saturating_add(numero - 1)],
                numero,
            ),
            EscenarioCarga::ComprasAleatorias => {
                let asiento = self.asiento_aleatorio(indice, semilla);
                self.reserva(vec![asiento], numero)
            }
            EscenarioCarga::TicketRepetido => SolicitudCliente::ValidarIngreso(
                IngresoRequestJson::nuevo(self.evento_id, self.ticket_id.clone(), numero),
            ),
        };

        match self.pedir_con_cache(&solicitud) {
            Ok((RespuestaServidor::ResultadoReserva(respuesta), _)) => Ok(respuesta.exito),
            Ok((RespuestaServidor::ResultadoIngreso(respuesta), _)) => Ok(respuesta.permitido),
            Ok((RespuestaServidor::Error { mensaje }, _)) => {
                Err(format!("el nodo respondió: {mensaje}"))
            }
            Ok((otra, _)) => Err(format!("respuesta inesperada: {otra:?}")),
            Err(error) => Err(error),
        }
    }

    /// Manda el pedido al líder cacheado de este evento, o a la dirección configurada
    /// si todavía no hay uno. Guarda la dirección que respondió para el próximo cliente.
    ///
    /// Si la dirección cacheada falla, se olvida y se reintenta una vez contra la
    /// dirección configurada. El `Mutex` no se sostiene durante `pedir_al_lider`.
    fn pedir_con_cache(
        &self,
        solicitud: &SolicitudCliente,
    ) -> Result<(RespuestaServidor, String), String> {
        let direcciones = {
            let cache = self
                .cache_lideres
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            direcciones_de_intento(&cache, self.evento_id, &self.direccion)
        };
        let mut ultimo_error = String::from("sin dirección de contacto");
        for (indice, direccion) in direcciones.iter().enumerate() {
            match pedir_al_lider(direccion, self.timeout, solicitud) {
                Ok((respuesta, destino)) => {
                    let mut cache = self
                        .cache_lideres
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner);
                    recordar_lider(&mut cache, self.evento_id, &destino);
                    return Ok((respuesta, destino));
                }
                Err(error) => {
                    if indice == 0 && direcciones.len() > 1 {
                        let mut cache = self
                            .cache_lideres
                            .lock()
                            .unwrap_or_else(PoisonError::into_inner);
                        if cache.get(&self.evento_id).map(String::as_str)
                            == Some(direccion.as_str())
                        {
                            cache.remove(&self.evento_id);
                        }
                    }
                    ultimo_error = error;
                }
            }
        }
        Err(ultimo_error)
    }

    /// Cuenta los resultados de todos los clientes y calcula sus latencias.
    fn resumir(
        &self,
        escenario: EscenarioCarga,
        salidas: &[(Result<bool, String>, Duration)],
    ) -> ResultadoCarga {
        let exitosos = salidas
            .iter()
            .filter(|(r, _)| matches!(r, Ok(true)))
            .count();
        let rechazados = salidas
            .iter()
            .filter(|(r, _)| matches!(r, Ok(false)))
            .count();
        let errores = salidas.iter().filter(|(r, _)| r.is_err()).count();
        let primer_error = salidas.iter().find_map(|(r, _)| r.as_ref().err().cloned());

        let mut latencias: Vec<Duration> = salidas.iter().map(|(_, l)| *l).collect();
        latencias.sort_unstable();
        let en = |p: f64| {
            let indice = (latencias.len() as f64 * p) as usize;
            latencias
                .get(indice.min(latencias.len().saturating_sub(1)))
                .copied()
                .unwrap_or(Duration::ZERO)
        };

        let tope_exitos = match escenario {
            EscenarioCarga::ComprasAleatorias => Some(self.capacidad as usize),
            _ => None,
        };

        ResultadoCarga {
            escenario,
            clientes: self.clientes,
            exitosos,
            rechazados,
            errores,
            duracion: latencias.last().copied().unwrap_or(Duration::ZERO),
            latencia_p50: en(0.5),
            latencia_p99: en(0.99),
            primer_error,
            tope_exitos,
        }
    }
}

/// Direcciones a probar, en orden: el líder cacheado de `evento_id` y, si es otra,
/// la dirección configurada como respaldo.
fn direcciones_de_intento(
    cache: &HashMap<u32, String>,
    evento_id: u32,
    configurada: &str,
) -> Vec<String> {
    match cache.get(&evento_id) {
        Some(cacheada) if cacheada != configurada => {
            vec![cacheada.clone(), configurada.to_owned()]
        }
        _ => vec![configurada.to_owned()],
    }
}

/// Guarda la dirección que respondió como líder de `evento_id`.
fn recordar_lider(cache: &mut HashMap<u32, String>, evento_id: u32, destino: &str) {
    cache.insert(evento_id, destino.to_owned());
}

#[cfg(test)]
mod tests {
    use super::{direcciones_de_intento, recordar_lider, ClienteCarga};

    #[test]
    fn sin_configurar_no_hay_correo() {
        let cliente = ClienteCarga::nuevo("127.0.0.1:1", 1);
        assert!(cliente.email_de_cliente(1).is_none());
    }

    #[test]
    fn el_correo_fijo_es_el_mismo_para_todos() {
        let mut cliente = ClienteCarga::nuevo("127.0.0.1:1", 2);
        cliente.email = Some(String::from("fijo@fi.uba.ar"));
        assert_eq!(
            cliente.email_de_cliente(1).as_deref(),
            Some("fijo@fi.uba.ar")
        );
        assert_eq!(cliente.email_de_cliente(2), cliente.email_de_cliente(1));
    }

    #[test]
    fn el_correo_aleatorio_cambia_con_el_cliente() {
        let mut cliente = ClienteCarga::nuevo("127.0.0.1:1", 2);
        cliente.email_aleatorio = true;
        let primero = cliente.email_de_cliente(1).expect("correo del cliente 1");
        let segundo = cliente.email_de_cliente(2).expect("correo del cliente 2");
        assert!(primero.starts_with("carga-1-"));
        assert!(segundo.starts_with("carga-2-"));
        assert!(primero.ends_with("@fi.uba.ar"));
        assert_ne!(primero, segundo);
    }

    #[test]
    fn la_cache_guarda_un_lider_por_evento_y_reserva_la_direccion_base() {
        let cliente = ClienteCarga::nuevo("127.0.0.1:1", 1);
        let mut cache = cliente
            .cache_lideres
            .lock()
            .expect("la caché arranca sin envenenar");
        assert_eq!(
            direcciones_de_intento(&cache, 1, &cliente.direccion),
            vec![String::from("127.0.0.1:1")]
        );

        recordar_lider(&mut cache, 1, "127.0.0.1:9000");
        recordar_lider(&mut cache, 2, "127.0.0.1:9002");
        assert_eq!(
            direcciones_de_intento(&cache, 1, &cliente.direccion),
            vec![String::from("127.0.0.1:9000"), String::from("127.0.0.1:1")]
        );
        assert_eq!(
            direcciones_de_intento(&cache, 2, &cliente.direccion),
            vec![String::from("127.0.0.1:9002"), String::from("127.0.0.1:1")]
        );
        assert_eq!(
            direcciones_de_intento(&cache, 3, &cliente.direccion),
            vec![String::from("127.0.0.1:1")]
        );

        recordar_lider(&mut cache, 1, "127.0.0.1:1");
        assert_eq!(
            direcciones_de_intento(&cache, 1, &cliente.direccion),
            vec![String::from("127.0.0.1:1")],
            "si el líder cacheado es la dirección base no se prueba dos veces"
        );
        recordar_lider(&mut cache, 1, "127.0.0.1:9001");
        assert_eq!(cache.get(&1).map(String::as_str), Some("127.0.0.1:9001"));
        assert_eq!(cache.get(&2).map(String::as_str), Some("127.0.0.1:9002"));
    }
}
