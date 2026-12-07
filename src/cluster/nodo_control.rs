//! Actor dueño del estado del cluster: elección Chang-Roberts y cambio de rol.

use crate::cluster::enlace_sucesor::EnlaceSucesor;
use crate::cluster::estado_cluster::EstadoCluster;
use crate::cluster::evento_control::EventoControl;
use crate::cluster::mensaje_control::MensajeControl;
use crate::cluster::rol_nodo::RolNodo;
use crate::cluster::ubicacion_shard::UbicacionShard;
use crate::cluster::vista_control::VistaControl;
use crate::constantes::TIMEOUT_ELECCION_MS;
use std::collections::BTreeSet;
use std::sync::mpsc::{self, Receiver, RecvTimeoutError, Sender};
use std::sync::{Arc, PoisonError, RwLock};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

/// Acción que se ejecuta cada vez que cambia el rol del nodo local.
type ObservadorRol = Box<dyn FnMut(RolNodo) + Send>;

/// Acción que se ejecuta al comprometer una vista `(ronda, vivos)`.
///
/// Recibe la vista anterior y la nueva. Corre en el hilo del actor: si hace I/O
/// tiene que lanzar un hilo aparte y volver enseguida, porque el actor publica el
/// estado recién después. Así la barrera de promoción ya está activa cuando otro
/// hilo observa la vista nueva.
type ObservadorVista = Box<dyn FnMut(&VistaControl, &VistaControl) + Send>;

/// Proveedor del progreso WAL acumulado (`total_seq`) del nodo local para la elección.
type ProveedorSeq = Arc<dyn Fn() -> u64 + Send + Sync>;

/// Actor del plano de control: único hilo que modifica el [`EstadoCluster`].
///
/// Atiende los [`EventoControl`] de a uno y en orden de llegada, así cada transición
/// (recibir `Eleccion`, recibir `Coordinador`, detectar una caída) se aplica completa
/// antes de mirar el siguiente evento. Después de cada transición publica una copia
/// del estado en un `Arc<RwLock<_>>` que el resto del proceso solo lee.
///
/// No hace I/O de red: los mensajes del anillo los entrega el hilo de
/// [`EnlaceSucesor`] a través de un canal.
///
/// # Elección Chang-Roberts con rondas
///
/// - Iniciar: pasar a la ronda siguiente y enviar `Eleccion` con el id propio y
///   `vivos` conteniendo solo a este nodo.
/// - Al reenviar `Eleccion`, cada nodo agrega su id a `vivos` si no estaba. La lista
///   viaja con el token: no es un conjunto aparte ni hace falta otro lock.
/// - Recibir `Eleccion` con un candidato mayor al propio: reenviarlo, sumándose a `vivos`.
/// - Recibir uno menor: reenviar el propio id (y sumarse a `vivos`), salvo que el nodo
///   ya participe de la ronda (entonces ya circula un id mayor y el token se descarta).
/// - Recibir el propio id: el token dio la vuelta. Se anuncia
///   `Coordinador { ronda, lider_id, vivos }` solo si
///   [`UbicacionShard::tiene_quorum_vista`] acepta esa lista (mayoría estricta de la
///   membresía). Sin quórum el token se descarta y la elección se repite al vencer
///   el timeout: una minoría no publica vista ni líder.
/// - Cada nodo aplica ese `Coordinador` y lo reenvía una sola vez por ronda. La vista
///   queda en [`EstadoCluster::vivos`] y [`EstadoCluster::ids_vivos`] deja de inventar
///   la membresía completa. Si en la ronda ya se reenvió un id mayor, el token propio
///   se descarta: salteó a ese nodo porque todavía no estaba levantado, y proclamarse
///   daría dos líderes en la ronda.
/// - Una `Eleccion` de una ronda más nueva reemplaza a la actual. Una de una ronda
///   vieja (o de la ronda ya resuelta) viene de un nodo que se perdió la elección,
///   por ejemplo uno que recién arranca: si no hay otra en curso, se inicia una nueva
///   para que el anuncio también le llegue.
/// - Un token cuyo `mejor_id` ya pasó por este nodo en la ronda dio la vuelta sin
///   encontrar a su dueño (cayó): se descarta y la elección se repite al vencer
///   [`TIMEOUT_ELECCION_MS`].
pub struct NodoControl {
    estado: EstadoCluster,
    publicado: Arc<RwLock<EstadoCluster>>,
    eventos: Receiver<EventoControl>,
    enlace: Sender<MensajeControl>,
    reenviados: BTreeSet<(u64, u32)>,
    ronda_resuelta: u64,
    seq_ronda: u64,
    vencimiento_eleccion: Option<Instant>,
    timeout_eleccion: Duration,
    proveedor_seq: ProveedorSeq,
    reelegir_al_caer_miembro: bool,
    al_cambiar_rol: Option<ObservadorRol>,
    al_cambiar_vista: Option<ObservadorVista>,
}

impl NodoControl {
    /// Crea el actor a partir del estado inicial, el canal de eventos que atenderá y el
    /// canal hacia el hilo que entrega los mensajes del anillo.
    pub fn nuevo(
        estado: EstadoCluster,
        eventos: Receiver<EventoControl>,
        enlace: Sender<MensajeControl>,
    ) -> Self {
        let ronda_resuelta = if estado.lider.is_some() {
            estado.ronda
        } else {
            0
        };
        Self {
            publicado: Arc::new(RwLock::new(estado.clone())),
            estado,
            eventos,
            enlace,
            reenviados: BTreeSet::new(),
            ronda_resuelta,
            seq_ronda: 0,
            vencimiento_eleccion: None,
            timeout_eleccion: Duration::from_millis(TIMEOUT_ELECCION_MS),
            proveedor_seq: Arc::new(|| 0),
            reelegir_al_caer_miembro: false,
            al_cambiar_rol: None,
            al_cambiar_vista: None,
        }
    }

    /// Crea el actor junto con un [`EnlaceSucesor`] por TCP hacia los demás miembros.
    ///
    /// Devuelve también el emisor de eventos, que se reparte entre el servidor de
    /// control y el monitor de heartbeat.
    pub fn sobre_tcp(estado: EstadoCluster) -> (Self, Sender<EventoControl>) {
        let (emisor, receptor) = mpsc::channel();
        let enlace = EnlaceSucesor::iniciar(&estado, emisor.clone());
        (Self::nuevo(estado, receptor, enlace), emisor)
    }

    /// Cambia el tiempo máximo que puede durar una elección sin anuncio `Coordinador`.
    pub fn con_timeout_eleccion(mut self, timeout: Duration) -> Self {
        self.timeout_eleccion = timeout;
        self
    }

    /// Registra la acción a ejecutar cuando cambia el rol local (por ejemplo, un log).
    /// Se ejecuta en el hilo del actor, así que debe ser una operación local y corta.
    pub fn con_observador_rol(mut self, observador: impl FnMut(RolNodo) + Send + 'static) -> Self {
        self.al_cambiar_rol = Some(Box::new(observador));
        self
    }

    /// Registra la acción a ejecutar cuando se compromete una vista `(ronda, vivos)`.
    ///
    /// No se dispara al empezar una elección ni cuando una minoría no alcanza quórum:
    /// solo cuando un `Coordinador` válido cambia la ronda, el líder global o `vivos`.
    /// Se ejecuta en el hilo del actor, antes de publicar el estado. Si hace I/O de red
    /// debe lanzar un hilo aparte y volver enseguida.
    pub fn con_observador_vista(
        mut self,
        observador: impl FnMut(&VistaControl, &VistaControl) + Send + 'static,
    ) -> Self {
        self.al_cambiar_vista = Some(Box::new(observador));
        self
    }

    /// Configura el proveedor del progreso WAL (`total_seq`) usado en la elección Chang-Roberts.
    ///
    /// El candidato con mayor `(total_seq, id_nodo)` gana la elección, evitando que un nodo
    /// atrasado desplace a uno con registros más recientes.
    pub fn con_proveedor_seq(mut self, proveedor: Arc<dyn Fn() -> u64 + Send + Sync>) -> Self {
        self.proveedor_seq = proveedor;
        self
    }

    /// Cuando está activo (modo sharding en `nodo_backend`), una caída confirmada por
    /// [`crate::cluster::MonitorHeartbeat`] de cualquier miembro presente en `vivos` dispara
    /// una elección nueva para recomputar `(ronda, vivos)` y hacer failover del shard que ese
    /// nodo lideraba, aunque no sea el líder global del anillo.
    pub fn con_reeleccion_al_caer_miembro(mut self, activo: bool) -> Self {
        self.reelegir_al_caer_miembro = activo;
        self
    }

    /// Devuelve la copia de solo lectura del estado que publica el actor.
    pub fn estado_publicado(&self) -> Arc<RwLock<EstadoCluster>> {
        Arc::clone(&self.publicado)
    }

    /// Lanza el actor en un hilo propio.
    pub fn iniciar(self) -> JoinHandle<()> {
        thread::spawn(move || self.ejecutar())
    }

    /// Atiende eventos hasta recibir [`EventoControl::Detener`] o hasta que se
    /// descarten todos los emisores. Si al arrancar no hay líder, inicia una elección.
    pub fn ejecutar(mut self) {
        if self.estado.lider.is_none() {
            let anterior = self.estado.clone();
            self.iniciar_eleccion();
            self.publicar_cambios(&anterior);
        }

        loop {
            let evento = match self.vencimiento_eleccion {
                Some(vencimiento) => {
                    let espera = vencimiento.saturating_duration_since(Instant::now());
                    match self.eventos.recv_timeout(espera) {
                        Ok(evento) => Some(evento),
                        Err(RecvTimeoutError::Timeout) => None,
                        Err(RecvTimeoutError::Disconnected) => return,
                    }
                }
                None => match self.eventos.recv() {
                    Ok(evento) => Some(evento),
                    Err(_) => return,
                },
            };

            let anterior = self.estado.clone();
            match evento {
                Some(EventoControl::Detener) => return,
                Some(evento) => self.atender(evento),
                None => self.iniciar_eleccion(),
            }
            self.publicar_cambios(&anterior);
        }
    }

    /// Aplica un evento al estado local y encola los mensajes del anillo que genere.
    fn atender(&mut self, evento: EventoControl) {
        match evento {
            EventoControl::Mensaje(MensajeControl::Eleccion {
                ronda,
                mejor_id,
                mejor_seq,
                vivos,
            }) => {
                self.recibir_eleccion(ronda, mejor_seq, mejor_id, &vivos);
            }
            EventoControl::Mensaje(MensajeControl::Coordinador {
                ronda,
                lider_id,
                vivos,
            }) => {
                self.recibir_coordinador(ronda, lider_id, &vivos);
            }
            EventoControl::SucesorCaido { id } => {
                // Error puntual de envío en `EnlaceSucesor`: solo olvida si era el líder global,
                // evitando tormentas de elecciones ante congestión momentánea bajo ráfagas.
                if self.estado.lider == Some(id) {
                    self.olvidar_lider();
                }
                self.elegir_si_falta_lider();
            }
            EventoControl::MiembroCaidoHeartbeat { id } => {
                if self.estado.lider == Some(id) {
                    self.olvidar_lider();
                }
                if self.reelegir_al_caer_miembro
                    && self.estado.vivos.contains(&id)
                    && !self.eleccion_en_curso()
                {
                    self.iniciar_eleccion();
                } else {
                    self.elegir_si_falta_lider();
                }
            }
            EventoControl::SucesorRecuperado { .. } => {
                if !self.eleccion_en_curso() {
                    self.iniciar_eleccion();
                }
            }
            EventoControl::Mensaje(
                MensajeControl::Heartbeat
                | MensajeControl::SyncWal { .. }
                | MensajeControl::SyncWalLote { .. }
                | MensajeControl::AvanzarCommit { .. }
                | MensajeControl::PedirSync { .. }
                | MensajeControl::PedirResumen { .. },
            )
            | EventoControl::Detener => {}
        }
    }

    /// Indica si hay una elección iniciada cuyo `Coordinador` todavía no llegó.
    fn eleccion_en_curso(&self) -> bool {
        self.ronda_resuelta < self.estado.ronda
    }

    /// Devuelve el progreso WAL actual (`total_seq`) del nodo local.
    fn mi_seq(&self) -> u64 {
        (self.proveedor_seq)()
    }

    /// Inicia una elección en la ronda siguiente, proponiendo `(seq_ronda, id_propio)`.
    fn iniciar_eleccion(&mut self) {
        let ronda = self.estado.ronda.saturating_add(1);
        self.adoptar_ronda(ronda);
        self.reenviar_eleccion(ronda, self.seq_ronda, self.estado.id_propio, &[]);
    }

    /// Inicia una elección si no hay líder conocido ni otra elección en curso.
    fn elegir_si_falta_lider(&mut self) {
        if self.estado.lider.is_none() && !self.eleccion_en_curso() {
            self.iniciar_eleccion();
        }
    }

    /// Olvida al líder conocido, salvo que el líder sea el propio nodo.
    fn olvidar_lider(&mut self) {
        if !self.estado.es_lider() {
            self.estado.lider = None;
        }
    }

    /// Pasa a una ronda más nueva: congela `seq_ronda`, olvida lo reenviado y arranca su temporizador.
    /// El líder anterior se conserva hasta que llegue el `Coordinador` de la ronda.
    fn adoptar_ronda(&mut self, ronda: u64) {
        self.estado.ronda = ronda;
        self.seq_ronda = self.mi_seq();
        self.reenviados.clear();
        self.vencimiento_eleccion = Some(Instant::now() + self.timeout_eleccion);
    }

    /// Procesa un token de elección según Chang-Roberts comparando `(mejor_seq, mejor_id)`.
    ///
    /// `vivos` es la lista que ya trae el token. Este nodo se suma recién al reenviarlo
    /// o al cerrar la vuelta, para no anotarse dos veces si el token vuelve.
    fn recibir_eleccion(&mut self, ronda: u64, mejor_seq: u64, mejor_id: u32, vivos: &[u32]) {
        let ronda_resuelta = ronda == self.estado.ronda && !self.eleccion_en_curso();
        if ronda < self.estado.ronda || ronda_resuelta {
            if !self.eleccion_en_curso() {
                self.iniciar_eleccion();
            }
            return;
        }
        if ronda > self.estado.ronda {
            self.adoptar_ronda(ronda);
        }

        let propio = (self.seq_ronda, self.estado.id_propio);
        let entrante = (mejor_seq, mejor_id);
        if entrante == propio && self.reenviados.contains(&propio) {
            if self.reenviados.last() == Some(&propio) {
                self.proclamarse(ronda, vivos);
            }
        } else if entrante > propio {
            if !self.reenviados.contains(&entrante) {
                self.reenviar_eleccion(ronda, mejor_seq, mejor_id, vivos);
            }
        } else if self.reenviados.is_empty() {
            self.reenviar_eleccion(ronda, propio.0, propio.1, vivos);
        }
    }

    /// Registra el candidato `(mejor_seq, mejor_id)` reenviado en la ronda y encola el token.
    ///
    /// Agrega el id local a `vivos` si todavía no estaba.
    fn reenviar_eleccion(&mut self, ronda: u64, mejor_seq: u64, mejor_id: u32, vivos: &[u32]) {
        self.reenviados.insert((mejor_seq, mejor_id));
        self.enviar(MensajeControl::Eleccion {
            ronda,
            mejor_id,
            mejor_seq,
            vivos: sumar_nodo(vivos, self.estado.id_propio),
        });
    }

    /// El token propio dio la vuelta: si `vivos` tiene mayoría, el nodo pasa a líder
    /// y anuncia `Coordinador` con esa vista. Si no, la ronda sigue abierta hasta el timeout.
    fn proclamarse(&mut self, ronda: u64, vivos: &[u32]) {
        let vivos = sumar_nodo(vivos, self.estado.id_propio);
        if !self.vista_tiene_quorum(&vivos) {
            println!(
                "[CONTROL] nodo #{} | ronda {} | {} nodo(s) en la vuelta, sin mayoría: no hay Coordinador",
                self.estado.id_propio,
                ronda,
                vivos.len()
            );
            return;
        }
        let id = self.estado.id_propio;
        if self.estado.aplicar_coordinador(ronda, id, &vivos) {
            self.resolver_ronda(ronda);
            self.enviar(MensajeControl::Coordinador {
                ronda,
                lider_id: id,
                vivos: self.estado.vivos.clone(),
            });
        }
    }

    /// Indica si `vivos` es mayoría estricta de la membresía configurada.
    fn vista_tiene_quorum(&self, vivos: &[u32]) -> bool {
        let ids: Vec<u32> = self.estado.miembros.keys().copied().collect();
        UbicacionShard::nuevo(ids, 1).tiene_quorum_vista(vivos)
    }

    /// Aplica el anuncio del líder y lo reenvía una sola vez por ronda.
    ///
    /// Se ignora si la ronda ya se resolvió (incluye el anuncio propio que vuelve al
    /// ganador), si es más vieja que la ronda en curso o si `vivos` no tiene quórum.
    /// Una minoría no puede instalar una vista aunque anuncie un líder.
    fn recibir_coordinador(&mut self, ronda: u64, lider_id: u32, vivos: &[u32]) {
        if ronda <= self.ronda_resuelta {
            return;
        }
        if !self.vista_tiene_quorum(vivos) {
            return;
        }
        if ronda > self.estado.ronda {
            self.reenviados.clear();
        }
        if !self.estado.aplicar_coordinador(ronda, lider_id, vivos) {
            return;
        }

        self.resolver_ronda(ronda);
        if lider_id != self.estado.id_propio {
            self.enviar(MensajeControl::Coordinador {
                ronda,
                lider_id,
                vivos: self.estado.vivos.clone(),
            });
        }
    }

    /// Marca la ronda como resuelta y detiene el temporizador de la elección.
    fn resolver_ronda(&mut self, ronda: u64) {
        self.ronda_resuelta = ronda;
        self.vencimiento_eleccion = None;
    }

    /// Encola un mensaje hacia el enlace. Si el enlace terminó, el mensaje se pierde y
    /// la elección se repite al vencer su temporizador.
    fn enviar(&self, mensaje: MensajeControl) {
        let _ = self.enlace.send(mensaje);
    }

    /// Publica la copia del estado si cambió y notifica una vista comprometida o un cambio de rol.
    fn publicar_cambios(&mut self, anterior: &EstadoCluster) {
        if self.estado == *anterior {
            return;
        }

        let lider_cambio = self.estado.lider != anterior.lider;
        // Durante la elección la ronda ya avanzó, pero la vista vieja sigue vigente.
        // El observador corre solo cuando el `Coordinador` cerró la ronda.
        let vista_comprometida = !self.eleccion_en_curso()
            && (self.estado.vivos != anterior.vivos
                || lider_cambio
                || self.estado.ronda != anterior.ronda);

        if lider_cambio || vista_comprometida {
            let lider = self
                .estado
                .lider
                .map_or_else(|| String::from("desconocido"), |id| format!("#{id}"));
            println!(
                "[CONTROL] nodo #{} | ronda {} | líder {} | rol {:?} | vivos {:?}",
                self.estado.id_propio, self.estado.ronda, lider, self.estado.rol, self.estado.vivos
            );
        }

        // El observador corre ANTES de publicar. Quien asume un shard sube `promoviendo`
        // antes de que otro hilo lea la vista nueva y acepte escrituras.
        if vista_comprometida {
            let antes = VistaControl::nueva(
                anterior.ronda,
                anterior.lider,
                anterior.rol,
                anterior.vivos.clone(),
            );
            let ahora = VistaControl::nueva(
                self.estado.ronda,
                self.estado.lider,
                self.estado.rol,
                self.estado.vivos.clone(),
            );
            if let Some(observador) = self.al_cambiar_vista.as_mut() {
                observador(&antes, &ahora);
            }
        }

        *self
            .publicado
            .write()
            .unwrap_or_else(PoisonError::into_inner) = self.estado.clone();

        if self.estado.rol != anterior.rol {
            if let Some(observador) = self.al_cambiar_rol.as_mut() {
                observador(self.estado.rol);
            }
        }
    }
}

/// Agrega `id` al final de `vivos` si todavía no está.
fn sumar_nodo(vivos: &[u32], id: u32) -> Vec<u32> {
    let mut vivos = vivos.to_vec();
    if !vivos.contains(&id) {
        vivos.push(id);
    }
    vivos
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cluster::nodo_par::NodoPar;

    type NodoSimulado = (NodoControl, Receiver<MensajeControl>);

    /// Máximo de entregas antes de declarar que la elección no converge.
    const MAX_ENTREGAS: usize = 1_000;

    fn crear_anillo(ids: &[u32]) -> Vec<NodoSimulado> {
        let pares: Vec<NodoPar> = ids
            .iter()
            .map(|&id| NodoPar::nuevo(id, "127.0.0.1", 8000, 7000))
            .collect();
        ids.iter()
            .map(|&id| {
                let estado = EstadoCluster::nuevo(id, &pares).unwrap();
                let (_emisor_eventos, eventos) = mpsc::channel();
                let (enlace, salida) = mpsc::channel();
                (NodoControl::nuevo(estado, eventos, enlace), salida)
            })
            .collect()
    }

    /// Índice del siguiente nodo vivo en el anillo; el propio si no queda otro.
    fn siguiente_vivo(anillo: &[NodoSimulado], desde: usize, caidos: &[u32]) -> usize {
        (1..=anillo.len())
            .map(|salto| (desde + salto) % anillo.len())
            .find(|&indice| !caidos.contains(&anillo[indice].0.estado.id_propio))
            .unwrap_or(desde)
    }

    /// Entrega los mensajes pendientes hasta que no quede ninguno, salteando a los
    /// caídos como lo hace el enlace. Devuelve la cantidad de mensajes entregados.
    fn propagar(anillo: &mut [NodoSimulado], caidos: &[u32]) -> usize {
        let mut entregas = 0;
        loop {
            let pendientes: Vec<(usize, MensajeControl)> = anillo
                .iter()
                .enumerate()
                .flat_map(|(indice, (_, salida))| salida.try_iter().map(move |m| (indice, m)))
                .collect();
            if pendientes.is_empty() {
                return entregas;
            }
            for (origen, mensaje) in pendientes {
                let destino = siguiente_vivo(anillo, origen, caidos);
                anillo[destino].0.atender(EventoControl::Mensaje(mensaje));
                entregas += 1;
                assert!(entregas < MAX_ENTREGAS, "la elección no converge");
            }
        }
    }

    fn assert_lider(anillo: &[NodoSimulado], lider: u32, caidos: &[u32]) {
        for (nodo, _) in anillo {
            let estado = &nodo.estado;
            if caidos.contains(&estado.id_propio) {
                continue;
            }
            assert_eq!(estado.lider, Some(lider), "nodo #{}", estado.id_propio);
            let rol = if estado.id_propio == lider {
                RolNodo::Lider
            } else {
                RolNodo::Seguidor
            };
            assert_eq!(estado.rol, rol, "nodo #{}", estado.id_propio);
            assert!(!nodo.eleccion_en_curso(), "nodo #{}", estado.id_propio);
        }
    }

    /// La vista comprometida de los nodos que no están en `caidos`.
    fn assert_vista(anillo: &[NodoSimulado], vivos: &[u32], caidos: &[u32]) {
        let mut esperados = vivos.to_vec();
        esperados.sort_unstable();
        for (nodo, _) in anillo {
            if caidos.contains(&nodo.estado.id_propio) {
                continue;
            }
            assert_eq!(
                nodo.estado.ids_vivos(),
                esperados,
                "vista del nodo #{}",
                nodo.estado.id_propio
            );
        }
    }

    #[test]
    fn un_solo_iniciador_elige_al_mayor_id() {
        let mut anillo = crear_anillo(&[1, 2, 3]);
        anillo[0].0.iniciar_eleccion();
        let entregas = propagar(&mut anillo, &[]);
        assert_lider(&anillo, 3, &[]);
        assert_vista(&anillo, &[1, 2, 3], &[]);
        assert_eq!(entregas, 5 + 3, "5 saltos de Eleccion y 3 de Coordinador");
    }

    #[test]
    fn varios_iniciadores_a_la_vez_convergen_en_un_lider() {
        let mut anillo = crear_anillo(&[1, 2, 3, 4]);
        for (nodo, _) in anillo.iter_mut() {
            nodo.iniciar_eleccion();
        }
        propagar(&mut anillo, &[]);
        assert_lider(&anillo, 4, &[]);
        assert_vista(&anillo, &[1, 2, 3, 4], &[]);
        assert!(anillo.iter().all(|(nodo, _)| nodo.estado.ronda == 1));
    }

    #[test]
    fn nodo_unico_se_elige_a_si_mismo() {
        let mut anillo = crear_anillo(&[5]);
        anillo[0].0.iniciar_eleccion();
        propagar(&mut anillo, &[]);
        assert_lider(&anillo, 5, &[]);
        assert_vista(&anillo, &[5], &[]);
    }

    #[test]
    fn coordinador_de_ronda_vieja_se_ignora() {
        let mut anillo = crear_anillo(&[1, 2, 3]);
        anillo[0].0.iniciar_eleccion();
        propagar(&mut anillo, &[]);
        anillo[0].0.iniciar_eleccion();
        propagar(&mut anillo, &[]);
        assert_eq!(anillo[0].0.estado.ronda, 2);

        let nodo = &mut anillo[0].0;
        nodo.atender(EventoControl::Mensaje(MensajeControl::Coordinador {
            ronda: 1,
            lider_id: 2,
            vivos: vec![1, 2, 3],
        }));
        assert_eq!(nodo.estado.lider, Some(3));
        assert!(anillo[0].1.try_recv().is_err(), "no se reenvía");
    }

    #[test]
    fn caida_del_lider_dispara_una_eleccion_sin_el() {
        let mut anillo = crear_anillo(&[1, 2, 3]);
        anillo[0].0.iniciar_eleccion();
        propagar(&mut anillo, &[]);
        assert_lider(&anillo, 3, &[]);

        anillo[0].0.atender(EventoControl::SucesorCaido { id: 3 });
        propagar(&mut anillo, &[3]);
        assert_lider(&anillo, 2, &[3]);
        assert_vista(&anillo, &[1, 2], &[3]);
    }

    #[test]
    fn caida_de_un_seguidor_no_dispara_eleccion() {
        let mut anillo = crear_anillo(&[1, 2, 3]);
        anillo[0].0.iniciar_eleccion();
        propagar(&mut anillo, &[]);

        anillo[0].0.atender(EventoControl::SucesorCaido { id: 2 });
        assert_eq!(propagar(&mut anillo, &[2]), 0);
        assert_lider(&anillo, 3, &[2]);
        assert_vista(&anillo, &[1, 2, 3], &[2]);
    }

    #[test]
    fn sucesor_recuperado_dispara_eleccion_y_unifica_lideres() {
        let mut anillo = crear_anillo(&[1, 2, 3]);
        anillo[0].0.iniciar_eleccion();
        propagar(&mut anillo, &[]);
        assert_lider(&anillo, 3, &[]);

        anillo[0].0.atender(EventoControl::SucesorCaido { id: 3 });
        propagar(&mut anillo, &[3]);
        assert_lider(&anillo, 2, &[3]);
        assert_eq!(anillo[2].0.estado.lider, Some(3));
        assert_eq!(anillo[2].0.estado.rol, RolNodo::Lider);

        anillo[0]
            .0
            .atender(EventoControl::SucesorRecuperado { id: 3 });
        propagar(&mut anillo, &[]);
        assert_lider(&anillo, 3, &[]);
    }

    #[test]
    fn sucesor_recuperado_no_inicia_otra_eleccion_si_ya_hay_una() {
        let mut anillo = crear_anillo(&[1, 2, 3]);
        anillo[0].0.iniciar_eleccion();
        assert!(anillo[0].0.eleccion_en_curso());
        let ronda = anillo[0].0.estado.ronda;
        let pendientes = anillo[0].1.try_iter().count();

        anillo[0]
            .0
            .atender(EventoControl::SucesorRecuperado { id: 3 });
        assert_eq!(anillo[0].0.estado.ronda, ronda);
        assert_eq!(anillo[0].1.try_iter().count(), 0);
        assert_eq!(pendientes, 1, "solo el token de la elección en curso");
    }

    #[test]
    fn token_de_un_candidato_caido_se_descarta() {
        let mut anillo = crear_anillo(&[1, 2, 3]);
        let nodo = &mut anillo[0].0;
        nodo.atender(EventoControl::Mensaje(MensajeControl::Eleccion {
            ronda: 1,
            mejor_id: 9,
            mejor_seq: 0,
            vivos: vec![9],
        }));
        assert!(anillo[0].1.try_recv().is_ok());

        let nodo = &mut anillo[0].0;
        nodo.atender(EventoControl::Mensaje(MensajeControl::Eleccion {
            ronda: 1,
            mejor_id: 9,
            mejor_seq: 0,
            vivos: vec![9, 1],
        }));
        assert!(
            anillo[0].1.try_recv().is_err(),
            "dio la vuelta: se descarta"
        );
        assert!(anillo[0].0.eleccion_en_curso());
    }

    #[test]
    fn token_propio_que_vuelve_despues_de_uno_mayor_no_proclama() {
        let mut anillo = crear_anillo(&[1, 2, 3]);
        let (nodo, salida) = &mut anillo[1];
        nodo.iniciar_eleccion();
        nodo.atender(EventoControl::Mensaje(MensajeControl::Eleccion {
            ronda: 1,
            mejor_id: 3,
            mejor_seq: 0,
            vivos: vec![3],
        }));
        nodo.atender(EventoControl::Mensaje(MensajeControl::Eleccion {
            ronda: 1,
            mejor_id: 2,
            mejor_seq: 0,
            vivos: vec![2],
        }));
        assert_eq!(nodo.estado.lider, None);
        assert_eq!(nodo.estado.rol, RolNodo::Seguidor);
        assert_eq!(
            salida.try_iter().count(),
            2,
            "solo los dos tokens reenviados"
        );

        nodo.atender(EventoControl::Mensaje(MensajeControl::Coordinador {
            ronda: 1,
            lider_id: 3,
            vivos: vec![1, 2, 3],
        }));
        assert_eq!(nodo.estado.lider, Some(3));
        assert_eq!(nodo.estado.ids_vivos(), vec![1, 2, 3]);
        assert!(!nodo.eleccion_en_curso());
    }

    #[test]
    fn nodo_que_se_suma_tarde_provoca_una_ronda_nueva() {
        let mut anillo = crear_anillo(&[1, 2, 3]);
        anillo[1].0.iniciar_eleccion();
        propagar(&mut anillo, &[1]);
        anillo[0].0.iniciar_eleccion();
        propagar(&mut anillo, &[]);
        assert_lider(&anillo, 3, &[]);

        let mut tardio = crear_anillo(&[1, 2, 3]).remove(0);
        tardio.0.iniciar_eleccion();
        let token = tardio.1.try_recv().unwrap();
        assert_eq!(
            token,
            MensajeControl::Eleccion {
                ronda: 1,
                mejor_id: 1,
                mejor_seq: 0,
                vivos: vec![1],
            }
        );
        anillo[0] = tardio;
        anillo[1].0.atender(EventoControl::Mensaje(token));
        propagar(&mut anillo, &[]);
        assert_lider(&anillo, 3, &[]);
        assert!(anillo.iter().all(|(nodo, _)| nodo.estado.ronda == 3));
    }

    #[test]
    fn eleccion_prioriza_mayor_seq_sobre_mayor_id() {
        let mut anillo = crear_anillo(&[1, 2, 3]);
        // Nodo 1 tiene el WAL más al día (seq 10) que Nodo 2 (seq 0) y Nodo 3 (seq 5)
        anillo[0].0 = std::mem::replace(&mut anillo[0].0, crear_anillo(&[1]).remove(0).0)
            .con_proveedor_seq(Arc::new(|| 10));
        anillo[2].0 = std::mem::replace(&mut anillo[2].0, crear_anillo(&[3]).remove(0).0)
            .con_proveedor_seq(Arc::new(|| 5));

        anillo[1].0.iniciar_eleccion();
        propagar(&mut anillo, &[]);
        assert_lider(&anillo, 1, &[]);
    }

    #[test]
    fn observador_recibe_el_cambio_de_rol() {
        let (emisor_rol, receptor_rol) = mpsc::channel();
        let pares = [NodoPar::nuevo(1, "127.0.0.1", 8000, 7000)];
        let estado = EstadoCluster::nuevo(1, &pares).unwrap();
        let (emisor_eventos, eventos) = mpsc::channel();
        let (enlace, salida) = mpsc::channel();
        let nodo = NodoControl::nuevo(estado, eventos, enlace).con_observador_rol(move |rol| {
            let _ = emisor_rol.send(rol);
        });
        let publicado = nodo.estado_publicado();
        let hilo = nodo.iniciar();

        let token = salida.recv().unwrap();
        emisor_eventos.send(EventoControl::Mensaje(token)).unwrap();
        assert_eq!(receptor_rol.recv().unwrap(), RolNodo::Lider);
        emisor_eventos.send(EventoControl::Detener).unwrap();
        hilo.join().unwrap();
        assert!(publicado.read().unwrap().es_lider());
        assert_eq!(publicado.read().unwrap().ids_vivos(), vec![1]);
    }

    #[test]
    fn minoria_no_cierra_vista_ni_proclama_lider() {
        let mut anillo = crear_anillo(&[1, 2, 3, 4, 5]);
        anillo[0].0.iniciar_eleccion();
        propagar(&mut anillo, &[3, 4, 5]);
        for (nodo, _) in anillo.iter().take(2) {
            assert_eq!(nodo.estado.lider, None, "nodo #{}", nodo.estado.id_propio);
            assert!(nodo.eleccion_en_curso(), "nodo #{}", nodo.estado.id_propio);
            assert!(
                nodo.estado.ids_vivos().is_empty(),
                "nodo #{}",
                nodo.estado.id_propio
            );
        }
    }

    #[test]
    fn mayoria_de_cinco_publica_solo_los_que_vieron_el_token() {
        let mut anillo = crear_anillo(&[1, 2, 3, 4, 5]);
        anillo[0].0.iniciar_eleccion();
        propagar(&mut anillo, &[4, 5]);
        assert_lider(&anillo, 3, &[4, 5]);
        assert_vista(&anillo, &[1, 2, 3], &[4, 5]);
    }

    #[test]
    fn coordinador_sin_quorum_no_instala_vista() {
        let mut anillo = crear_anillo(&[1, 2, 3, 4, 5]);
        anillo[0]
            .0
            .atender(EventoControl::Mensaje(MensajeControl::Coordinador {
                ronda: 1,
                lider_id: 1,
                vivos: vec![1, 2],
            }));
        assert_eq!(anillo[0].0.estado.lider, None);
        assert!(anillo[0].0.estado.ids_vivos().is_empty());
        assert!(anillo[0].1.try_recv().is_err(), "no se reenvía");
    }

    #[test]
    fn observador_de_vista_recibe_ronda_y_vivos() {
        let (emisor_vista, receptor_vista) = mpsc::channel();
        let pares = [NodoPar::nuevo(1, "127.0.0.1", 8000, 7000)];
        let estado = EstadoCluster::nuevo(1, &pares).unwrap();
        let (emisor_eventos, eventos) = mpsc::channel();
        let (enlace, salida) = mpsc::channel();
        let nodo = NodoControl::nuevo(estado, eventos, enlace).con_observador_vista(
            move |antes, ahora| {
                let _ = emisor_vista.send((
                    antes.vivos.clone(),
                    ahora.ronda,
                    ahora.lider,
                    ahora.rol,
                    ahora.vivos.clone(),
                ));
            },
        );
        let publicado = nodo.estado_publicado();
        let hilo = nodo.iniciar();

        let token = salida.recv().unwrap();
        emisor_eventos.send(EventoControl::Mensaje(token)).unwrap();
        let (vivos_antes, ronda, lider, rol, vivos) = receptor_vista.recv().unwrap();
        assert!(vivos_antes.is_empty());
        assert_eq!(ronda, 1);
        assert_eq!(lider, Some(1));
        assert_eq!(rol, RolNodo::Lider);
        assert_eq!(vivos, vec![1]);
        emisor_eventos.send(EventoControl::Detener).unwrap();
        hilo.join().unwrap();
        assert_eq!(publicado.read().unwrap().ids_vivos(), vec![1]);
    }
}
