# Guía de Demo en Vivo y Presentación

Guía rápida para ejecutar y explicar las demos en vivo del sistema **BestEffort** durante la presentación.

## 1. Preparación previa (antes de pasar a exponer)

1. Compilar los binarios optimizados una sola vez para evitar demoras en vivo:

   ```bash
   cargo build --release
   ```

2. Verificar la cartelera y precios configurados en `config.ini` (y en `configs/cluster_5_nodos.ini`):
   - **Evento 1:** `Final de Sudamericana - Boca Juniors vs Atlético Mineiro` (200 asientos, \$50.000).
   - **Evento 2:** `Primavera Sound Buenos Aires` (120 asientos, \$35.000).

3. Al lanzar cualquiera de las demos en Linux (Ubuntu/GNOME) o macOS, el script abre automáticamente **3 terminales adicionales** (`Mock Pagos`, `Mock Mail` y `Cliente Analytics` con `--limpiar`) y frena en `▶ [ENTER para continuar]` antes del Paso 1.

4. Acomodar las 4 ventanas en los 4 cuartos de la pantalla (en Ubuntu con *Tiling Assistant*: arrastrar cada ventana a una esquina o usar `Super + ←/→` y luego `Super + ↑/↓`):
   - **Arriba izquierda:** Terminal principal (`demo.sh`).
   - **Arriba derecha:** `Mock Pagos` (muestra `APROBADO`, `RECHAZADO`, `ERROR`, `REINTENTO (Idempotente)`).
   - **Abajo izquierda:** `Cliente Analytics` (tablero en vivo que sigue automáticamente al líder).
   - **Abajo derecha:** `Mock Mail` (muestra `ENVIADO` y `ERROR` con reintentos asíncronos).

## 2. Demo principal (`scripts/demo.sh`)

```bash
./scripts/demo.sh --sin-compilar
```

> Opciones útiles: `--config configs/cluster_5_nodos.ini` (cluster de 5 nodos), `--auto` (sin pausas).

### Guión paso a paso y qué señalar en cada terminal

| Paso | Qué demuestra | Qué señalar en pantalla |
| :--- | :--- | :--- |
| **1. Camino feliz** | Lectura local en réplica, redirección de analytics/escrituras al líder, compra en ambos eventos (\$50.000 y \$35.000) y molinete. | En `Mock Pagos` aparecen los cobros con precios distintos; en `Mock Mail` salen los mails; en `Cliente Analytics` suben ventas, recaudación e ingresados. |
| **2. Misma entrada** | 100 clientes simultáneos pidiendo los mismos asientos vía una réplica. | Redirección transparente al líder, 1 compra exitosa, 99 rechazos y cero sobreventa. |
| **3. Ticket repetido** | 100 molinetes presentando el mismo ticket en paralelo. | Entra exactamente 1, los otros 99 son denegados. |
| **4. Carga** | 150 clientes simultáneos comprando asientos distintos con cobro real (80 ms). | Concurrencia real sin bloquear el servidor (`Tokio` + `MotorDesacoplado` + `EscritorWal` + `SyncWalLote`), ráfaga visible en `Mock Pagos` y `Cliente Analytics`. |
| **5. Fallas externas** | `Mock Pagos` rechazando cobros y `Mock Mail` fallando los primeros envíos. | Un rechazo de pago libera los asientos; la falla de mail **no** frena la compra y el worker asíncrono reintenta hasta enviar. |
| **6. Caída del líder en medio de una compra** | `Mock Pagos` lento (2 s), compra en vuelo y `kill -9` al líder a los 0,5 s. | Elección de nuevo líder en anillo, `Cliente Analytics` cambia solo al nuevo puerto líder, y en `Mock Pagos` aparece `REINTENTO (Idempotente)` cuando el nuevo líder reconcilia la compra huérfana y la confirma sin cobrar doble. Ver detalle abajo. |
| **7. Reinicio con WAL** | El nodo caído vuelve a arrancar. | Reconstruye su estado desde disco (`WAL`) y se sincroniza con el cluster. |
| **8. Reportes impositivos** | Proceso batch `reporte_batch` diario y mensual. | Desglose por evento y por estado de pago. Puede ir **2 entradas atrás** del Analytics tras el Paso 6 (limitación conocida; ver abajo). |

### Paso 6 en detalle: failover + compra huérfana

Objetivo: mostrar que una compra a mitad de cobro **no se pierde ni se cobra dos veces** cuando cae el líder.

Secuencia que ejecuta el script:

1. El líder ya tiene ventas (pasos 1–5). En `config.ini` típico: ~158 entradas en el evento 1 antes de la caída.
2. Se reinicia `Mock Pagos` con `--latencia-ms 2000`.
3. Se dispara una compra en vuelo de asientos `[195, 196]` y a los ~0,5 s se hace `kill -9` al líder (cae mientras el cobro aún no respondió).
4. El anillo elige nuevo líder. `Cliente Analytics` sigue solo al nuevo puerto.
5. El nuevo líder corre `ResolutorHuerfanas`: consulta `mock_pagos` con `solo_consulta`. Si el cobro ya estaba aprobado en el caché de idempotencia, confirma la reserva (`VentaConfirmada` en el WAL) sin volver a debitar → en Mock Pagos se ve `REINTENTO (Idempotente)`.
6. Recién **después** de esa reconciliación el script restaura la latencia normal del mock. Si se matara `mock_pagos` antes, se borraría el caché y la huérfana quedaría en `reservados` (no confirmada).

Qué señalar en vivo:

- Antes: Analytics del evento 1 en **N** (ej. 158).
- Después: Analytics en **N+2** (ej. 160) y log `[FAILOVER] Huérfanas resueltas … 1 confirmada(s)`.
- No hay sobreventa: `[195, 196]` no se habían vendido antes.

### Paso 8 vs Analytics tras una huérfana (limitación conocida)

Tras el Paso 6 es normal que:

- **Cliente Analytics / verificación del script** muestren las entradas de la huérfana (ej. 160).
- **`reporte_batch` diario** cuente dos entradas menos en el evento 1 (ej. 158).

No es un fallo del script ni de la recuperación del cluster. Son dos caminos de persistencia distintos:

| Camino | Qué actualiza el failover | Efecto |
| :--- | :--- | :--- |
| Motor + WAL (`ResolutorHuerfanas` → `confirmar_reserva`) | Inventario y log de operaciones del nodo | Analytics y recovery ven la venta |
| `RegistroComprasBatch` (callbacks del `OrquestadorCompra`) | Archivos `ventas_….jsonl` / `pagos_….jsonl` | El resolutor **no** pasa por el orquestador, así que el reporte impositivo no anota esas +2 |

Cómo explicarlo en la presentación (una frase): *“El estado de negocio se recuperó por WAL; el batch impositivo solo registra compras del orquestador, no las confirmaciones del resolutor de huérfanas.”*

Eso **no** afecta la elección de líder ni el reinicio con WAL del Paso 7: la recuperación del sistema lee el WAL, no los JSONL del batch.

## 3. Demo multi-evento y sobrecarga (`scripts/demoMultiplesEventos.sh`)

Ideal para cerrar si sobran 2–3 minutos (usa `configs/cluster_5_nodos.ini` por defecto):

```bash
# Escenario 1: ráfagas en paralelo sobre ambos eventos sin interferencia entre sí
./scripts/demoMultiplesEventos.sh --sin-compilar compras-eventos-distintos

# Escenario 2: más clientes que butacas eligiendo asientos al azar en ambos eventos
./scripts/demoMultiplesEventos.sh --sin-compilar sobrecarga-aleatoria

# Escenario 3: caída del líder a mitad de una compra (equivalente al Paso 6 de demo.sh)
./scripts/demoMultiplesEventos.sh --sin-compilar --recuperacion-compra-huerfana
```

Al finalizar cualquiera de los escenarios, el script ejecuta los reportes batch diario y mensual sobre ambos eventos. En los de carga, además verifica cero sobreventa por evento.

### Escenario `--recuperacion-compra-huerfana` (Paso 6 modular)

Misma semántica que el Paso 6 de `demo.sh`, pero aislada (sin los pasos 1–5). Ideal para ensayar el failover en 1–2 minutos.

Qué demuestra, en orden:

1. **Ventas previas en el líder** (asientos `[1,2,3]` del evento 1 y `[1,2]` del evento 2), para que el failover parta de un estado con ventas reales.
2. **Reinicio de `Mock Pagos` con 2 s de latencia**, disparo de una compra en vuelo (`[195,196]`) y `kill -9` al líder a los 0,5 s.
3. **Elección de nuevo líder** en el anillo; `Cliente Analytics` sigue solo al nuevo puerto.
4. **Reconciliación de la compra huérfana**: el script **espera** a que termine `ResolutorHuerfanas` *sin* reiniciar aún `Mock Pagos` (el caché de idempotencia debe seguir vivo). En `Mock Pagos` aparece `REINTENTO (Idempotente)` y el nuevo líder confirma la reserva sin cobrar doble. Recién después se restaura la latencia normal del mock.

Qué señalar: ventas previas visibles en analytics → caída del líder → cambio de puerto líder en analytics → `REINTENTO (Idempotente)` en Mock Pagos → entradas del evento 1 = previas + 2.

Al final, el reporte batch puede mostrar menos entradas que Analytics por la misma limitación del Paso 8 (el resolutor no alimenta `RegistroComprasBatch`). El inventario y el WAL sí quedan consistentes.

## 4. Probar peticiones manuales en vivo (en medio de la demo, SOLO HACER SI ES NECESARIO)

**Sí, se pueden ejecutar en medio de la demo.** En cualquier pausa (`▶ [ENTER para continuar]`), los nodos backend, `Mock Pagos`, `Mock Mail` y `Cliente Analytics` siguen corriendo y escuchando en sus puertos TCP. Solo hay que abrir una terminal extra (sin tocar la de la demo) y mandar NDJSON directo.

> **Importante para no pisar los pasos siguientes de `demo.sh`:** usar asientos del **evento 2** (por ejemplo `[60, 61]`) o asientos altos libres del **evento 1** (por ejemplo `[180, 181]`), evitando `[1, 2, 3]`, `[10, 11, 12]`, `[20]`, `[191]` y `[195, 196]`.

### Paso a paso para copiar y pegar

1. **Definir el puerto del líder y la función `pedir` (funciona en cualquier Linux/macOS sin depender de `nc`):**

   Mirar el encabezado de `Cliente Analytics` para confirmar qué puerto es el líder actual (`8084` con `config.ini` de 3 nodos, `8088` con 5 nodos, o `8082` después de la caída del líder en el Paso 6).

   ```bash
   PUERTO_LIDER=8084
   PUERTO_REPLICA=8080

   pedir() {
     exec 3<>"/dev/tcp/127.0.0.1/$1"
     printf '%s\n' "$2" >&3
     IFS= read -r resp <&3
     exec 3<&- 3>&-
     echo "$resp"
   }
   ```

2. **Consultar la cartelera en una réplica (lectura local sin molestar al líder):**

   ```bash
   pedir "$PUERTO_REPLICA" '{"tipo":"ListarEventos"}'
   ```

3. **Pedir sugerencia de 2 asientos contiguos en *Primavera Sound Buenos Aires* (evento 2):**

   ```bash
   pedir "$PUERTO_LIDER" '{"tipo":"SugerirAsientos","evento_id":2,"cantidad":2}'
   ```

4. **Comprar 2 asientos arbitrarios con cualquier correo (ej. `[60, 61]`):**

   ```bash
   pedir "$PUERTO_LIDER" '{"tipo":"ReservarAsientos","evento_id":2,"asientos":[60,61],"cliente_id":999,"email":"corrector@fi.uba.ar"}'
   ```

   En ese instante se ve en vivo:
   - `Mock Pagos`: cobro de `$70000` (`2 × $35000`) en verde (`APROBADO`).
   - `Mock Mail`: envío en verde a `corrector@fi.uba.ar`.
   - `Cliente Analytics`: suben las entradas vendidas y la recaudación del evento 2.
   - Terminal de `demo.sh`: aparece la traza `▸` del nodo líder.

5. **Validar uno de los tickets devueltos en un molinete (reemplazar `TICKET_ID` por el devuelto en el paso 4):**

   ```bash
   TICKET_ID="EV2-S60-P..."
   # Primer intento: permitido
   pedir "$PUERTO_LIDER" "{\"tipo\":\"ValidarIngreso\",\"evento_id\":2,\"ticket_id\":\"$TICKET_ID\",\"molinete_id\":1}"
   # Segundo intento con el mismo ticket: denegado
   pedir "$PUERTO_LIDER" "{\"tipo\":\"ValidarIngreso\",\"evento_id\":2,\"ticket_id\":\"$TICKET_ID\",\"molinete_id\":2}"
   ```

### Alternativa rápida con `nc` (netcat-openbsd en Ubuntu)

```bash
echo '{"tipo":"ReservarAsientos","evento_id":2,"asientos":[62],"cliente_id":998,"email":"corrector@fi.uba.ar"}' | nc -N 127.0.0.1 8084
```
