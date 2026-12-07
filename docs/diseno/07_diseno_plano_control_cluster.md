# Diseño de la concurrencia del plano de control del cluster

> [!NOTE]
> **Estado: decidido (pendiente de validación del equipo).** Se elige la alternativa B (actor dueño del estado con canales `mpsc`). Lo que se dice sobre costo y latencia son **hipótesis**; el experimento propuesto está en la sección 7.

## 1. Alcance

El plano de control es todo lo que en `plan-venta-entradas.md` decide **quién es el líder**: la elección en anillo (Chang-Roberts), el anuncio `Coordinador`, el heartbeat al sucesor y el cambio de rol (abrir o cerrar el puerto de clientes). No incluye el plano de datos: las operaciones de negocio (`SugerirAsientos`, `ReservarAsientos`, `ValidarIngreso`) que los seguidores reenvían al líder siguen resolviéndose contra el motor (`MotorMutex` + `OrquestadorCompra`), cuya concurrencia ya está decidida en `docs/diseno/05_diseno_variantes_concurrencia.md` y la evolución de vista dinámica en `docs/desarrollo/11_vista_dinamica_y_cache_lider.md`.

El plano de control usa hilos de `std`. Los clientes los atiende el servidor asíncrono (`ServidorTcpAsync`, sobre el runtime Tokio), que es el único modo del nodo backend desde que se eliminó el servidor `Pool` (ver `docs/prompts/08_eliminacion_servidor_pool.md`).

## 2. Quién toca el estado del cluster

El estado es `EstadoCluster` (`src/cluster/estado_cluster.rs`): rol, líder conocido, ronda y membresía. Lo leen o escriben, de forma concurrente:

| Actor del proceso | Qué hace con el estado | Frecuencia |
| :--- | :--- | :--- |
| Hilos del servidor de control | Reciben `Eleccion`, `Coordinador`, `Heartbeat` (escriben) y `Operacion` (leen si son líder) | Baja, salvo `Operacion` |
| Monitor de heartbeat | Detecta la caída del sucesor y dispara una elección (escribe) | Periódica |
| Sesiones de clientes (seguidor) | Leen la dirección del líder y la lista de seguidores | Alta, una por solicitud |
| Cliente hacia el líder | Ante un fallo de RPC dispara una elección (escribe) | Rara |
| Puerto de clientes | Se abre o se cierra cuando cambia el rol | Rara |

Las escrituras son pocas pero tienen que aplicarse **en orden** y como una unidad: "recibí `Coordinador` de la ronda 5" y "venció el heartbeat" no pueden intercalarse a mitad de camino. Las lecturas son muchas y no deben esperar a la red.

## 3. Alternativas

### 3.1 Alternativa A: hilos que comparten `Arc<RwLock<EstadoCluster>>`

Cada hilo de la tabla toma el lock de escritura, aplica su cambio y, si corresponde, envía el siguiente mensaje del anillo.

- **Pros:** es lo más directo a partir del código actual; no agrega tipos.
- **Contras y riesgos:**
  - **Lock retenido durante I/O.** Reenviar `Eleccion` al sucesor implica conectar por TCP, y si el sucesor está caído el `connect` espera hasta el timeout. Si el envío ocurre con el lock tomado, todas las sesiones de clientes quedan bloqueadas leyendo el líder durante ese tiempo. Soltar el lock antes de enviar exige partir cada transición en "decidir con lock" y "enviar sin lock", y entre ambas otro hilo puede haber cambiado el estado.
  - **Condiciones de carrera entre transiciones.** Ejemplo: el monitor lee `lider = Some(3)` y decide iniciar elección porque venció el heartbeat; antes de que escriba, llega `Coordinador { ronda: 6, lider_id: 3 }` y otro hilo lo aplica; el monitor escribe `lider = None` y arranca una ronda innecesaria. Evitarlo obliga a hacer cada transición completa dentro de una sola sección crítica, lo que vuelve al problema anterior.
  - **Deadlock.** Con un solo lock no hay espera circular dentro del proceso. Pero en cuanto se agregue un segundo lock (por ejemplo, el del puerto de clientes al cambiar de rol) aparece el riesgo de tomarlos en distinto orden. Las cuatro condiciones de Coffman (exclusión mutua, retención y espera, no expropiación y espera circular) quedan a merced de la disciplina de orden de locks.
  - **Starvation.** `std::sync::RwLock` no garantiza una política entre lectores y escritores en todas las plataformas: con muchas sesiones leyendo, una escritura de cambio de rol puede demorarse.

### 3.2 Alternativa B: actor dueño del estado con canales `mpsc` (elegida)

Un único hilo, el actor `NodoControl`, es el dueño de `EstadoCluster`. Todo lo que quiere cambiarlo le manda un evento por un `mpsc::Sender`; el actor los atiende **de a uno, en orden de llegada**. Después de cada transición publica una copia del estado en un `Arc<RwLock<EstadoCluster>>` que los demás solo leen.

- **Pros:**
  - **Transiciones atómicas sin locks de negocio.** Cada evento se aplica completo antes de mirar el siguiente, así que la carrera del ejemplo anterior no puede ocurrir: si el `Coordinador` llega primero, el vencimiento del heartbeat se evalúa con el líder ya actualizado.
  - **Lecturas que no esperan a la red.** Las sesiones toman el lock de lectura de la copia, clonan lo que necesitan (dirección del líder, lista de seguidores) y lo sueltan antes de hacer I/O. El lock de escritura de la copia solo lo toma el actor, para un `clone` en memoria.
  - **Ya hay precedente en el repositorio.** `MotorMpsc` usa el mismo patrón (un hilo dueño por evento), con el mismo argumento de ausencia de deadlock.
- **Contras:**
  - Más tipos y un hilo más por proceso.
  - Los lectores ven una copia que puede estar un evento atrasada. Es inherente al sistema distribuido (un seguidor también puede creer en un líder que acaba de caer) y se resuelve igual: el líder viejo responde `NoSoyLider` o el RPC falla, y se reintenta.
  - La cola del actor no tiene límite. Los eventos de control son pocos y periódicos, así que no se espera crecimiento.

### 3.3 Alternativa C: Tokio (tareas y canales asíncronos)

El actor sería una tarea con `tokio::sync::mpsc` y los envíos al sucesor serían `async`, sin bloquear hilos.

- **Pros:** el I/O no bloqueante elimina el problema del `connect` lento; los timeouts se expresan con `tokio::time::timeout`.
- **Contras:** cuando se tomó la decisión, el servidor de clientes por defecto era el `Pool` bloqueante, y usar Tokio solo para el control obligaba a mantener dos modelos en el mismo proceso o a duplicar la lógica entre los modos `Pool` y `Async`. No aportaba nada que la alternativa B no resolviera con hilos. Hoy los clientes ya corren sobre Tokio; el plano de control sigue con hilos y se comunica con el runtime solo a través de `PuertoClientes`.

## 4. Decisión

Se elige la **alternativa B**. Las reglas de diseño que salen de esa elección, y que deben respetar los archivos del plan:

1. **El actor no hace I/O de red bloqueante.** Reenviar `Eleccion` o `Coordinador` al sucesor puede tardar hasta un timeout. El actor deja el mensaje en un segundo canal hacia un hilo `EnlaceSucesor`, que lo envía, prueba el siguiente nodo con `orden_reintento()` si el sucesor no responde, y avisa al actor con un evento `SucesorCaido { id }` si un nodo no contestó. Así el actor nunca queda esperando a la red y sigue atendiendo heartbeats.
2. **El servidor de control no espera al actor.** Al recibir `Eleccion`, `Coordinador` o `Heartbeat`, el hilo de la conexión encola el evento y responde `Ack` en el acto. El resultado de la elección se observa en la copia publicada, no en la respuesta.
3. **Las operaciones de negocio no pasan por el actor.** Un `MensajeControl::Operacion` que llega al líder lo atiende el hilo de la conexión directamente contra la `SesionCliente` local, después de leer la copia para confirmar que sigue siendo líder (si no, responde `NoSoyLider { lider_id }`). Pasarlas por el actor serializaría todas las compras detrás de un cobro que puede tardar 25 s.
4. **Los temporizadores son productores de eventos.** El monitor de heartbeat y el cliente hacia el líder no modifican el estado: envían `SucesorCaido` o `LiderInalcanzable` al actor, que decide si corresponde una elección nueva.
5. **El cambio de rol lo ejecuta el actor.** Cuando una transición cambia el rol, el actor llama a `PuertoClientes` para abrir o cerrar el listener. Son operaciones locales y cortas: abrir un socket y lanzar la tarea de `accept` en el runtime Tokio, o enviar la señal de detención por un canal `watch` y esperar a que esa tarea termine.

### 4.1 Tipos nuevos que agrega la decisión

Además de los archivos que ya lista el plan (`mensaje_control.rs`, `respuesta_control.rs`, `servidor_control.rs`, `nodo_control.rs`, `monitor_heartbeat.rs`, `cliente_lider.rs`), la decisión agrega, un tipo por archivo:

- `evento_control.rs`: enum de lo que recibe el actor: `Mensaje(MensajeControl)` (desde el servidor de control), `SucesorCaido { id }`, `LiderInalcanzable` y `Detener`.
- `enlace_sucesor.rs`: hilo que envía al sucesor los mensajes del anillo, con reintento sobre `orden_reintento()`.

### 4.2 Esquema

```mermaid
flowchart LR
    ServidorControl["Hilos del servidor de control"] -->|"EventoControl::Mensaje"| Actor["NodoControl (dueño de EstadoCluster)"]
    Monitor["MonitorHeartbeat"] -->|"SucesorCaido"| Actor
    ClienteLider["ClienteLider"] -->|"LiderInalcanzable"| Actor
    Enlace["EnlaceSucesor"] -->|"SucesorCaido"| Actor
    Actor -->|"Eleccion o Coordinador a enviar"| Enlace
    Actor -->|"abrir o cerrar"| Puerto["PuertoClientes"]
    Actor -->|"publica copia"| Copia["Arc RwLock EstadoCluster"]
    Copia -.->|"lectura"| Sesiones["Sesiones de clientes"]
    Copia -.->|"lectura"| ServidorControl
    Copia -.->|"lectura"| ClienteLider
```

## 5. Análisis de deadlock, starvation y carreras

- **Deadlock dentro del proceso.** Los envíos por `mpsc::channel()` (sin límite) nunca bloquean, así que ningún productor espera al actor y el actor no espera a ningún productor: no hay espera circular. El único lock es el de la copia publicada; ningún hilo lo retiene mientras toma otro lock o hace I/O, así que no se cumple "retención y espera".
- **Deadlock entre procesos.** Cada nodo envía al sucesor y recibe del antecesor por sockets distintos, con hilos distintos (`EnlaceSucesor` para enviar, servidor de control para recibir). Como el servidor de control responde `Ack` sin esperar al actor, dos nodos que se envían mensajes a la vez no se bloquean entre sí aunque el anillo forme un ciclo.
- **Starvation.** El actor atiende en orden FIFO, así que ningún evento queda postergado indefinidamente. La copia se escribe solo en cambios de estado (pocos por elección), así que los lectores no impiden que la escritura avance.
- **Carreras.** Todas las transiciones de `EstadoCluster` ocurren en un solo hilo. La ronda (`ronda: u64`) descarta un `Coordinador` de una elección vieja que llegue tarde, que es la única carrera que queda y es de origen distribuido, no local.
- **Livelock.** Si varios nodos inician elección a la vez, Chang-Roberts converge porque cada nodo solo reenvía el mayor `mejor_id` visto; los mensajes con un id menor se absorben.

## 6. Riesgos residuales

- **Pánico del actor.** Si el hilo del actor termina, los `Sender` empiezan a fallar y la copia queda congelada. El `main` del nodo debe esperar (`join`) al actor y terminar el proceso si este termina, para que el resto del anillo detecte la caída por heartbeat en lugar de convivir con un nodo zombi.
- **Copia atrasada.** Un seguidor puede reenviar una operación a un líder que acaba de perder el rol. Lo cubre `NoSoyLider` y el reintento de `ClienteLider`, como prevé el plan.

## 7. Experimento propuesto

Para el check-in, medir con 3 y 5 procesos `nodo_backend` en la misma máquina:

- tiempo desde el arranque del último proceso hasta que todos conocen al líder;
- tiempo de failover: desde que se mata al líder hasta que un seguidor vuelve a aceptar compras;
- cantidad de mensajes de control por elección (Chang-Roberts usa O(N²) mensajes en el peor caso, cuando todos inician a la vez, y O(N) para el anuncio).

Los resultados irán en `docs/experimentos/` cuando existan.
