# Vista dinámica `(ronda, vivos)` y caché de líder

Este documento explica la integración de las secciones 2.1 y 2.2 de
`10_guia_integracion_reentrega_equipo.md`: la vista de nodos vivos deja de ser
un puente y el cliente de carga recuerda al líder de cada evento.

---

## 1. Qué cambió

1. `Eleccion` y `Coordinador` llevan `vivos: Vec<u32>` con `#[serde(default)]`.
   Un mensaje viejo, sin ese campo, se lee como lista vacía.
2. Cada nodo que reenvía `Eleccion` agrega su id a esa lista si no estaba.
   Al cerrar la vuelta, el ganador publica `Coordinador` solo si
   `UbicacionShard::tiene_quorum_vista` acepta la lista (mayoría estricta de
   la membresía, contando cada id una sola vez).
3. `EstadoCluster` guarda esa vista. `ids_vivos()` la devuelve. Hasta el
   primer `Coordinador` aceptado está vacía: ya no se finge que todos los
   miembros configurados están vivos.
4. `nodo_backend` actualiza la época con la ronda de esa vista y corre la
   promoción (`promoviendo`, catch-up, `comprometer_pendientes_locales`,
   `ResolutorHuerfanas`) cuando el nodo local pasa a ser líder de algún
   evento, aunque no sea el líder global del anillo.
5. `ClienteCarga` recuerda la última dirección que respondió, por `evento_id`.

`mejor_seq` sigue en `Eleccion`. El punto 4 de la guía lo marca como limpieza
opcional. El actor todavía compara `(mejor_seq, mejor_id)` si alguien
configura un proveedor, y el test `eleccion_prioriza_mayor_seq_sobre_mayor_id`
documenta ese desempate. `nodo_backend` no pasa `total_seq`, así que en el
proceso real la secuencia congelada es 0 y gana el mayor id. Sacar el campo
cambiaría el protocolo sin aportar nada a la vista.

---

## 2. Alternativas de la vista y por qué quedó en el token

La vista tiene que ser la misma en todos los nodos que aceptan el
`Coordinador`, y el actor de control sigue siendo el único hilo que escribe
`EstadoCluster`.

| Opción | Cómo se juntan los vivos | Riesgo |
| :--- | :--- | :--- |
| A. Lista dentro de `Eleccion` | Cada salto agrega su id. El ganador publica esa lista si hay quórum. | Un token que no da la vuelta completa ve solo a quienes lo reenviaron. En el anillo, el token ganador pasa por todos los que están alcanzables. |
| B. Cada nodo anuncia su vida por un canal aparte | Heartbeat directo al líder, que arma el conjunto. | Segundo protocolo, y el líder tendría que esperar a todos antes de cerrar la ronda. Más mensajes y una espera que el anillo ya no necesita. |
| C. `RwLock<HashSet<u32>>` escrito por el monitor de heartbeat | El monitor saca ids cuando vence un heartbeat. | Dos hilos escriben la membresía. Hay que ordenar ese lock con el `RwLock` del estado y con el actor, y una falla transitoria de red borra un nodo sin pasar por la elección. |

Quedó la opción A. No agrega locks: `vivos` viaja en el mensaje y el actor lo
copia al estado cuando aplica `Coordinador`. El observador corre en ese mismo
hilo, antes de publicar el `RwLock`, y si tiene que hablar por TCP lanza otro
hilo. No toma el lock del estado ni espera la red, así que no se suma una
condición de espera circular a las que ya tenía el actor.

El quórum es el de `UbicacionShard::tiene_quorum_vista`: más de `N/2` miembros
distintos. Con 5 nodos hacen falta 3. Una minoría puede circular un token,
pero no publica líder ni vista; el timeout de la elección abre otra ronda.
Eso corta el cerebro dividido: los dos lados de una partición no pueden
cerrar vista a la vez, porque solo uno puede tener mayoría.

La caída de un seguidor no abre elección. Ese criterio ya estaba y el test
`caida_de_un_seguidor_no_dispara_eleccion` lo fija. La vista se rearma en las
elecciones que el actor ya dispara: arranque, caída del líder global y
reincorporación de un nodo. Si cae un líder de shard que no es el líder
global, sigue figurando en `vivos` hasta la próxima de esas elecciones. El
enlace lo saltea para los mensajes del anillo, pero el ruteo de clientes
sigue la vista comprometida.

---

## 3. Promoción por shard

Antes, el observador corría solo cuando cambiaba el líder global y, si el
nodo era ese líder, promovía todos sus eventos. Con sharding, el líder de un
evento es la primera réplica viva del grupo, que puede no ser el líder del
anillo.

Ahora el observador recibe la vista anterior y la nueva
(`VistaControl`). `UbicacionShard::liderazgo_recien_asumido` devuelve los
eventos cuyo líder pasa a ser el nodo local. Si la lista no está vacía:

1. Se incrementa `promoviendo` antes de publicar la vista, para que una
   escritura no entre mientras el catch-up no terminó.
2. Se pide el WAL a los otros ids de la vista nueva (no a los que ya
   quedaron afuera: esperarles solo consume el timeout).
3. Se comprometen los eventos recién asumidos.
4. Las huérfanas se resuelven solo para esos eventos.

La época que se escribe es `ahora.ronda`, la de la vista aceptada. Antes se
leía la ronda publicada, que todavía era la vieja, y se le sumaba 1. Si la
ronda saltaba más de uno, la época quedaba corta.

Si la vista cambia y este nodo no asume eventos nuevos, y el líder global
pasa a ser otro nodo, se mantiene el catch-up contra ese líder. Si el líder
global no cambió, no se abre otra sincronización.

---

## 4. Caché de líder en el cliente de carga

`pedir_al_lider` ya sigue `NoSoyLider` cuando trae dirección. En una ráfaga,
el primer cliente paga esa redirección y los siguientes pueden evitarla.

La caché es un `HashMap<u32, String>` detrás de `Mutex`, compartido por los
hilos de la ráfaga y por los clones del `ClienteCarga`. El mutex se toma solo
para leer o guardar una dirección. El TCP corre sin ese lock: no hay espera
circular con el nodo ni contención mientras dura el pedido.

Si la dirección cacheada no contesta, se borra (solo si sigue siendo la misma
que falló) y se reintenta una vez contra la dirección configurada. Un líder
viejo no deja colgada a la ráfaga. Si la respuesta llega, se guarda el
destino final, así el próximo cliente de ese `evento_id` arranca ahí. Otro
`evento_id` tiene su propia entrada.

No se usó un canal para la caché: la sección crítica es un insert de un
`String`, y un actor extra no cambia la latencia del pedido.

---

## 5. Tests

Unitarios nuevos o ampliados, todos en `cargo test --lib` (46 pruebas, todas
verdes):

- `eleccion_y_coordinador_sin_vivos_se_leen_con_lista_vacia`
- `ids_repetidos_no_inflan_el_quorum_de_vista`
- `liderazgo_recien_asumido_solo_incluye_eventos_que_cambian_de_dueno`
- `minoria_no_cierra_vista_ni_proclama_lider`
- `mayoria_de_cinco_publica_solo_los_que_vieron_el_token`
- `coordinador_sin_quorum_no_instala_vista`
- `observador_de_vista_recibe_ronda_y_vivos`
- `test_ids_vivos_empieza_vacio_hasta_el_coordinador`
- `la_cache_guarda_un_lider_por_evento_y_reserva_la_direccion_base`

Las elecciones que ya existían (`un_solo_iniciador_elige_al_mayor_id`,
caída del líder, varios iniciadores, prioridad por `mejor_seq`) siguen
eligiendo al mismo nodo y, además, dejan en `ids_vivos` solo a quienes
vieron el token.

`sharding_failover_de_shard_scatter_gather_y_redireccion` armaba el estado
sin `Coordinador` y dependía del puente (todos los miembros “vivos”). Ahora
instala la vista `[1, 2, 3, 4, 5]` de forma explícita. El líder del evento 5
sigue siendo el nodo 1, que es lo que el test afirma.

También quedaron verdes los tests de integración que arman cluster o clientes
sobre esta API: `test_cluster_preparacion`, `test_cluster_control`,
`test_red_sesion`, `test_reentrega_persistencia_cluster` y `test_cliente_carga`.

---

## 6. Qué queda afuera de este cambio

- La prueba de punta a punta con 5 procesos y `configs/cluster_5_nodos.ini`
  (sección 4 de la guía).
- Sacar `mejor_seq`, si más adelante se quiere achicar el mensaje.
- Abrir elección cuando cae un líder de shard que no es el líder global.
  Hoy la vista no lo saca hasta la próxima elección de las que ya existen.
