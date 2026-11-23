# Guía para la Reunión 1 y Resumen Ejecutivo del TP

> [!TIP]
> **Para leer en 5 minutos con el mate antes de arrancar la reunión.** Este
> documento resume de qué trata realmente el TP, cuáles son las reglas de oro de
> la cátedra (incluyendo las aclaraciones de Discord) y les da una agenda paso a
> paso para definir todo hoy mismo y llegar al **Check-in 1 (en 3 días)** con
> decisiones claras y un prototipo andando.

---

## 1. ¿De qué trata el TP en criollo? (La idea simple detrás del enunciado)

Imaginen **Ticketek / AllAccess cuando salen a la venta las entradas de la
Selección o Taylor Swift**, sumado al **día del partido cuando 60.000 personas
pasan por los molinetes**.

No nos piden hacer una página web linda ni usar bases de datos reales (nada de
PostgreSQL, ni HTTP complejo, ni interfaces gráficas). **Todo son programas de
consola en Rust comunicándose por sockets TCP/UDP y escribiendo archivos/logs.**

El sistema tiene **3 momentos clave**:

1. **La Venta (Alta concurrencia sobre estado compartido)**:
   - Miles de clientes (simulados por procesos nuestros) quieren ver qué
     partidos/eventos hay, pedir que el sistema les **sugiera $N$ asientos
     contiguos** (confirmado por el profe en Discord: el mensaje es simplemente
     *"Sugerir N"* para un evento) y comprarlos.
   - **El problema concurrente**: Si quedan los asientos `[10, 11, 12]` y dos
     personas piden 3 asientos al mismo tiempo, **no se los podemos vender a los
     dos**, ni tampoco podemos dejar que uno reserve `[10, 11]` y el otro
     `[11, 12]`. La reserva + pago + envío de mail debe ser **atómica y
     aislada**.
   - Para cobrar, nuestro servidor le habla por socket a un **Mock de Pagos**
     (que puede tardar, aprobar, rechazar o caerse). Si aprueba, le habla a un
     **Mock de Mails** para mandar las entradas (IDs). Si el pago falla, **hay
     que liberar los asientos inmediatamente**.
2. **El Día del Partido - Molinetes (Altísima carga de lectura/escritura)**:
   - Miles de personas pasan por los molinetes mandando el `ID` de su entrada.
   - **El problema concurrente**: Validar rapidísimo que la entrada existe, está
     paga y **marcarla como usada atómicamente** para que dos personas no entren
     al mismo tiempo con una copia del mismo QR/ID.
3. **Monitoreo y Reportes (Lectura consistente sin frenar las ventas)**:
   - **Analytics en vivo**: Poder consultar en tiempo real cuántas entradas se
     vendieron y cuánta gente ya entró al estadio.
   - **Procesos Batch (Impositivos)**: Un proceso **diario** que reporta las
     ventas concretadas del día, y uno **mensual** que agrupa las operaciones
     del procesador de pagos por estado final (aprobadas, rechazadas, etc.).

### ¿Por qué es un sistema Distribuido además de Concurrente?

Porque **no hay un único servidor central**. Tenemos un **cluster de Nodos de
Backend** (procesos separados corriendo en distintas terminales/puertos).

- Si el **Nodo 1** se cae a mitad de una venta o mientras tiene entradas
  vendidas, el **Nodo 2** o **Nodo 3** tiene que enterarse, no perder la
  información de qué asientos ya estaban vendidos/reservados, y seguir
  atendiendo a los clientes.

---

## 2. Reglas de Oro de la Cátedra (Enunciado + Discord)

> [!CAUTION]
> Violar cualquiera de estas reglas puede costar una reentrega o desaprobar. Ya
> están configuradas en [`AGENTS.md`](../AGENTS.md) para que la IA las respete
> siempre.

1. **Solo `std` + Crates autorizados en Discord**:
   - **Confirmado por `triforcexp` (24/10)**: Se permite **`serde` en cualquiera
     de sus variantes** (`serde`, `serde_json`, `serde_yaml`) y **`rust-ini`**
     para archivos de configuración `.ini`.
   - Para el resto (sockets, hilos, canales, mutexes), usar `std` de Rust
     (salvo que en clase evalúen un prototipo específico con `tokio`/`actix`
     visto en la materia).
2. **UN `struct` / `enum` por archivo `.rs`**:
   - *"Cada tipo de dato implementado debe ser colocado en una unidad de
     compilación (archivo fuente) independiente."*
   - Si creamos `struct Evento` y `struct Asiento`, van en `evento.rs` y
     `asiento.rs` separados.
3. **Cero `unsafe`, cero warnings de compilador y cero warnings de
   `cargo clippy`**.
4. **Todo documentado con `///` (`cargo doc`) y formateado con `cargo fmt`**.
5. **Requisito "Sugerir N" (Confirmado por `triforcexp` el 29/10)**:
   - No hace falta sugerir cerca de un asiento específico. El cliente pide
     `"Sugerir N"` asientos para un evento, y el sistema le propone un conjunto
     de $N$ asientos disponibles (idealmente contiguos; si no hay $N$
     contiguos, los mejores $N$ disponibles o informa según definamos en el
     protocolo).
6. **Metodología con IA y Prototipos**:
   - No quieren que le digamos a la IA *"haceme el TP"*. Quieren ver **cómo
     pensamos opciones de diseño, cómo usamos la IA para discutir/prototipar
     Opción A vs Opción B, qué métricas tomamos (CPU, RAM, tiempo de respuesta,
     complejidad)** y **qué le corregimos nosotros a la IA**. Todo prompt e
     iteración se guarda en [`docs/prompts/`](./prompts/).

---

## 3. ¿Es muy jodido o más fácil de lo que parece?

Es mucho más abordable de lo que parece si mantienen los componentes simples:

- **Dónde se complica la gente (y fracasa)**: Queriendo inventar protocolos
  binarios dificilísimos sin `serde`, haciendo lógica de negocio rebuscada para
  los estadios, o intentando hacer consenso distribuido nivel Raft/Paxos desde
  el día 1.
- **Dónde está el secreto para sacarse un DESTACADO**:
  1. Usar **`serde_json` delimitado por saltos de línea (`\n`) sobre TCP**. Así
     leer y escribir en un socket es simplemente hacer `BufReader::read_line()`
     y `serde_json::from_str()`. ¡Cero dolor de cabeza parseando bytes!
  2. Modelar el estadio de forma simple: por ejemplo, un vector o matriz de
     asientos donde cada asiento tiene un estado (`Libre`,
     `ReservadoTemporal(usuario, timestamp)`, `Vendido(ticket_id)`).
  3. Concentrar el esfuerzo en lo que mira la cátedra: **buena sincronización en
     memoria (`RwLock`, `Mutex`, canales `mpsc`)**, **un algoritmo distribuido
     claro (ej. Líder-Réplica con elección Bully/Ring o Sharding por evento con
     backup)**, y **comparar prototipos con métricas reales**.

---

## 4. Agenda Paso a Paso para la Reunión de Hoy (60 a 90 min)

### Bloque 1: Alinear visión y entender el flujo (15 min)

- Repasar juntos el diagrama de arquitectura en
  [`01_arquitectura_y_decisiones_diseno.md`][arq].
- Entender el ciclo de vida de una compra:
  `Cliente` $\rightarrow$ `Listar Eventos / Sugerir N` $\rightarrow$
  `Reservar Asientos (Lock/TTL)` $\rightarrow$ `Mock Pagos` $\rightarrow$
  `Confirmar Venta + Mock Mail (o Liberar si falla)` $\rightarrow$
  `Replicar estado a otros nodos`.

### Bloque 2: Discutir 4 Puntos de Diseño para el Check-in 1 (30 min)

No tienen que tener todo el código final hoy, pero sí **plantear las hipótesis
que vamos a comparar**:

1. **Topología Distribuida de los Nodos Backend**:
   - *Alternativa A (Líder Único + Réplicas Pasivas/Lectura)*: Un nodo es el
     Líder que procesa las escrituras (reservas/ventas) y replica el log/estado
     a los seguidores. Si el líder muere, hacen **Leader Election (Bully o
     Ring)**.
   - *Alternativa B (Particionado / Líder por Evento)*: El Nodo 1 es líder del
     Partido A (y réplica del B), el Nodo 2 es líder del Partido B (y réplica
     del A). Escala mejor porque reparte la carga de escritura.
2. **Concurrencia Interna en cada Nodo (Sockets y Estado)**:
   - *Prototipo 1*: Hilos del SO (`std::thread` / ThreadPool propio) + estado
     compartido con `Arc<RwLock<EstadoEvento>>`.
   - *Prototipo 2*: Modelo de Actores / Canales (`std::sync::mpsc`) donde un
     hilo dueño de cada Evento procesa mensajes secuencialmente sin locks
     compartidos (o Async si lo vieron en clase).
3. **Manejo de Reserva y Pago Externo (No bloquear todo el estadio)**:
   - **¡Pregunta trampa típica de los profes!**: Si un usuario pide comprar y
     llamamos al Mock de Pagos (que tarda 500ms por red), **¿dejamos lockeado el
     `Mutex` del evento durante esos 500ms?**
   - **Respuesta correcta**: ¡NO! Si lockeás el evento mientras esperás la red,
     nadie más puede ni ver ni reservar otros asientos (secuencializás todo el
     servidor).
   - **Solución en 2 fases (Reserva Temporal / Two-Phase)**:
     1. Tomamos el lock en memoria (microsegundos), pasamos los asientos libres
        a estado `Reservado(cliente_id, expira_en)` y **soltamos el lock**.
     2. Fuera del lock, hablamos por socket con el Mock de Pagos.
     3. Al volver la respuesta, tomamos el lock un microsegundo: si pagó OK
        pasa a `Vendido(ticket_id)` (y avisamos a los otros nodos); si rechazó o
        dio timeout, vuelve a `Libre`.
4. **Protocolo de Comunicación**:
   - Definir que todos los procesos hablan **TCP con mensajes JSON por línea
     (NDJSON)** usando `serde_json`, y se configuran con un archivo `config.ini`
     usando `rust-ini`.

### Bloque 3: Dividir Tareas para el Check-in 1 con Demo (15 min)

Somos 3 integrantes. Para que en 3 días el ayudante vea no solo diapositivas
sino **terminales corriendo y hablando entre sí**, podemos dividir así:

- **Integrante 1 (Protocolo + Mocks Externos)**:
  - *Tarea*: Crear el workspace de Cargo, el protocolo de mensajes común
    (`serde_json`) y los dos servidores Mock (`mock_pagos` y `mock_mail`) que
    escuchan por TCP, imprimen en consola lo que reciben y simulan
    demoras/fallos configurables.
  - *Entregable*: Binarios `mock_pagos` y `mock_mail` andando y documentados.
- **Integrante 2 (Core de Concurrencia + Prototipo A vs B)**:
  - *Tarea*: Implementar la lógica de un `Evento` y sus `Asientos` (con
    `"Sugerir N"` contiguos y reserva en 2 fases) y armar el mini-benchmark
    comparando `RwLock/Mutex` vs `Canales (MPSC)` bajo alta concurrencia de
    hilos locales.
  - *Entregable*: Primer experimento con métricas reales (tiempo de respuesta y
    CPU) para mostrar en el Check-in.
- **Integrante 3 (Nodo Servidor TCP + Cliente Simulador)**:
  - *Tarea*: Levantar el esqueleto del `nodo_servidor` que acepta múltiples
    clientes por socket TCP y el `cliente_simulador` que lanza $K$ hilos
    concurrentes intentando comprar asientos del mismo evento al mismo tiempo.
  - *Entregable*: Demo en vivo: 50 clientes concurrentes queriendo comprar en
    una cancha de 20 asientos $\rightarrow$ 0 sobreventas.

---

## 5. ¿Qué espera ver el Ayudante en el Check-in 1?

Según el mensaje de `triforcexp` en Discord:

> *"El check-in es una reunión virtual donde cada equipo va a presentar avance,
> con foco en mostrar qué problemas tuvieron y qué soluciones emplearon. Estimen
> 30 minutos por equipo... todos los equipos del mismo ayudante se conectan a la
> reunión y van presentando; así compartimos lecciones aprendidas."*

Si en esos 30 minutos ustedes muestran:

1. **Diagrama de arquitectura general** y cómo pensaron la **reserva en 2
   fases** para no bloquear el estadio durante el llamado al Mock de Pagos.
2. **Las opciones de diseño que están evaluando** (ej. ThreadPool + `RwLock` vs
   Actores/Canales, y Líder-Réplica con Bully vs Particionado por evento).
3. **Un primer micro-experimento o prototipo corriendo en consola** (los Mocks +
   1 Nodo + 1 script de carga chocando por los mismos asientos sin sobrevender).
4. **El registro prolijo de cómo usaron la IA** (`docs/prompts/`) mostrando qué
   le preguntaron y qué decisiones o correcciones tomaron ustedes.

Van a estar muy por encima de la media desde la primera semana.

[arq]: ../diseno/01_arquitectura_y_decisiones_diseno.md
