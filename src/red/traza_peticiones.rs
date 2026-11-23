//! Traza en vivo de las peticiones que atiende un nodo.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::{self, Receiver, SyncSender, TrySendError};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use crate::constantes::{
    TRAZA_CAPACIDAD_COLA, TRAZA_INACTIVIDAD_PLEGADO_MS, TRAZA_MAX_TANDA, TRAZA_TOPE_TANDA_MS,
    TRAZA_UMBRAL_PLEGADO,
};
use crate::red::linea_traza::LineaTraza;

/// Muestra cada petición que atiende el nodo, con su respuesta y lo que tardó.
///
/// Quien atiende la petición solo **encola** una línea; un hilo aparte la imprime. La cola es
/// acotada: si se llena, la línea se descarta y se cuenta, y la traza avisa cuántas se
/// perdieron. Así, mirar la traza nunca frena a las ventas, aunque lleguen cientos de
/// peticiones a la vez y el terminal sea más lento que ellas.
///
/// Cuando llegan muchas juntas, el hilo escritor puede **plegarlas**: muestra la primera de cada
/// tipo de resultado y cuenta cuántas más hubo. Cien compras rechazadas por el mismo motivo
/// ocupan dos líneas en vez de cien, y la única compra que salió bien sigue a la vista.
pub struct TrazaPeticiones {
    etiqueta: String,
    emisor: SyncSender<LineaTraza>,
    omitidas: Arc<AtomicU64>,
}

impl TrazaPeticiones {
    /// Crea una traza que escribe por la salida estándar, con `etiqueta` para identificar al nodo.
    ///
    /// Con `plegar`, las ráfagas se resumen (ver [`plegar`](Self::plegar)); sin él, se muestra
    /// una línea por cada petición.
    pub fn sobre_stdout(etiqueta: impl Into<String>, plegar: bool) -> Self {
        Self::con_destino(etiqueta, TRAZA_CAPACIDAD_COLA, plegar, |linea| {
            println!("{linea}")
        })
    }

    /// Crea una traza que entrega cada línea a `destino`, con una cola de `capacidad` líneas.
    ///
    /// El destino corre en un hilo propio. Si es más lento que las peticiones, la cola se
    /// llena y se descartan líneas.
    pub fn con_destino(
        etiqueta: impl Into<String>,
        capacidad: usize,
        plegar: bool,
        destino: impl FnMut(&str) + Send + 'static,
    ) -> Self {
        let (emisor, receptor) = mpsc::sync_channel::<LineaTraza>(capacidad.max(1));
        let omitidas = Arc::new(AtomicU64::new(0));
        let contador = Arc::clone(&omitidas);
        thread::spawn(move || escribir(&receptor, destino, &contador, plegar));
        Self {
            etiqueta: etiqueta.into(),
            emisor,
            omitidas,
        }
    }

    /// Crea una traza que junta las líneas en memoria, una por petición, para las pruebas.
    ///
    /// Devuelve la traza y la lista donde van apareciendo las líneas.
    pub fn en_memoria(capacidad: usize) -> (Self, Arc<Mutex<Vec<String>>>) {
        Self::en_memoria_con(capacidad, false)
    }

    /// Igual que [`en_memoria`](Self::en_memoria), pero plegando las ráfagas.
    pub fn en_memoria_plegando(capacidad: usize) -> (Self, Arc<Mutex<Vec<String>>>) {
        Self::en_memoria_con(capacidad, true)
    }

    fn en_memoria_con(capacidad: usize, plegar: bool) -> (Self, Arc<Mutex<Vec<String>>>) {
        let lineas = Arc::new(Mutex::new(Vec::new()));
        let destino = Arc::clone(&lineas);
        let traza = Self::con_destino(String::from("nodo"), capacidad, plegar, move |linea| {
            if let Ok(mut lineas) = destino.lock() {
                lineas.push(linea.to_owned());
            }
        });
        (traza, lineas)
    }

    /// Anota una petición ya resuelta. No espera: si la cola está llena, la descarta.
    pub fn registrar(&self, solicitud: &str, respuesta: &str, duracion: Duration) {
        let linea = LineaTraza {
            hora: hora_utc(),
            etiqueta: self.etiqueta.clone(),
            solicitud: solicitud.to_owned(),
            respuesta: respuesta.to_owned(),
            duracion,
        };
        match self.emisor.try_send(linea) {
            Ok(()) => {}
            Err(TrySendError::Full(_)) => {
                self.omitidas.fetch_add(1, Ordering::Relaxed);
            }
            // El hilo escritor terminó: no hay a dónde mostrar nada.
            Err(TrySendError::Disconnected(_)) => {}
        }
    }

    /// Cantidad de peticiones descartadas que todavía no se informaron.
    pub fn omitidas_pendientes(&self) -> u64 {
        self.omitidas.load(Ordering::Relaxed)
    }

    /// Convierte una tanda de peticiones llegadas juntas en las líneas que se muestran.
    ///
    /// Una tanda corta se muestra entera. Una larga se pliega: por cada tipo de resultado (mismo
    /// nodo, misma operación y misma clase de respuesta) sale la primera petición y, si hubo más,
    /// una línea que dice cuántas. Los tipos aparecen en el orden en que llegaron, y un resultado
    /// que ocurrió una sola vez, como la única compra exitosa, queda siempre a la vista.
    pub fn plegar(tanda: &[LineaTraza]) -> Vec<String> {
        if tanda.len() <= TRAZA_UMBRAL_PLEGADO {
            return tanda.iter().map(LineaTraza::formatear).collect();
        }

        let mut grupos: Vec<(String, &LineaTraza, usize)> = Vec::new();
        let mut posicion: HashMap<String, usize> = HashMap::new();
        for linea in tanda {
            let firma = linea.firma();
            match posicion.get(&firma) {
                Some(&indice) => grupos[indice].2 += 1,
                None => {
                    posicion.insert(firma.clone(), grupos.len());
                    grupos.push((firma, linea, 1));
                }
            }
        }

        let mut lineas = Vec::new();
        for (firma, primera, cantidad) in grupos {
            lineas.push(primera.formatear());
            if cantidad > 1 {
                lineas.push(format!(
                    "[petición] … y {} más como la anterior ({firma})",
                    cantidad - 1
                ));
            }
        }
        lineas
    }
}

/// Bucle del hilo escritor: junta las peticiones en tandas, las muestra y avisa de las perdidas.
fn escribir(
    receptor: &Receiver<LineaTraza>,
    mut destino: impl FnMut(&str),
    omitidas: &AtomicU64,
    plegar: bool,
) {
    while let Ok(primera) = receptor.recv() {
        let mut tanda = vec![primera];
        if plegar {
            // Se sigue juntando mientras las peticiones lleguen pegadas: la tanda termina cuando
            // hay una pausa, o al llegar al tope de tiempo si la ráfaga no para. Así una petición
            // aislada sale casi enseguida y una ráfaga larga no se demora indefinidamente.
            let tope = Instant::now() + Duration::from_millis(TRAZA_TOPE_TANDA_MS);
            let inactividad = Duration::from_millis(TRAZA_INACTIVIDAD_PLEGADO_MS);
            while tanda.len() < TRAZA_MAX_TANDA {
                let restante = tope.saturating_duration_since(Instant::now());
                if restante.is_zero() {
                    break;
                }
                match receptor.recv_timeout(restante.min(inactividad)) {
                    Ok(linea) => tanda.push(linea),
                    Err(_) => break,
                }
            }
        }

        let lineas = if plegar {
            TrazaPeticiones::plegar(&tanda)
        } else {
            tanda.iter().map(LineaTraza::formatear).collect()
        };
        for linea in &lineas {
            destino(linea);
        }

        let perdidas = omitidas.swap(0, Ordering::Relaxed);
        if perdidas > 0 {
            destino(&format!(
                "[petición] ⚠ {perdidas} petición(es) sin mostrar: la traza no daba abasto"
            ));
        }
    }
}

/// Hora UTC con milisegundos (`HH:MM:SS.mmm`).
fn hora_utc() -> String {
    let milisegundos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|desde_epoca| desde_epoca.as_millis())
        .unwrap_or(0);
    let del_dia = milisegundos % 86_400_000;
    format!(
        "{:02}:{:02}:{:02}.{:03}",
        del_dia / 3_600_000,
        del_dia % 3_600_000 / 60_000,
        del_dia % 60_000 / 1_000,
        del_dia % 1_000
    )
}
