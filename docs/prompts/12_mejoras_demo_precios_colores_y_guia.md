# Registro de Interacción con IA #12 - Mejoras de Demo en Vivo, Precios por Evento, Colores y Guía de Presentación

- **Fecha**: 2026-11-24
- **Integrante(s)**: Matias Ezequiel Dundic (con validación del equipo BestEffort)
- **Componente / Decisión**: Endurecimiento de `ServidorTcpAsync` (backpressure real) y `ClienteCarga` (pool acotado de hilos), soporte multi-terminal en Linux para `scripts/demo.sh` y `scripts/demoMultiplesEventos.sh`, tablero `--limpiar` en `cliente_analytics`, escenario en vivo de caída del líder en medio de una compra con reconciliación de huérfanas, soporte de precios configurables por evento, paleta de colores de alto contraste en las 4 terminales y guía operativa de presentación.
- **Modelo / Herramienta utilizada**: Asistente de IA en IDE sobre rama `mejora-casos-de-demo`.

---

## 1. Contexto y Objetivo de la Consulta

De cara a la defensa oral y demo en vivo del TP, el equipo necesitaba:

1. Corregir fallos bajo ráfagas extremas de `cliente_carga` (errores `EAGAIN` / `Resource temporarily unavailable` al spawnear miles de hilos OS en paralelo y descarte de conexiones al saturar el semáforo del servidor).
2. Dejar las demos listas para correr en **4 terminales simultáneas** en Linux (Ubuntu/GNOME) además de macOS: terminal principal, `Mock Pagos`, `Mock Mail` y `Cliente Analytics` en modo tablero limpio (`--limpiar`).
3. Demostrar visualmente la caída del líder (`kill -9`) **en medio de una compra en vuelo** y la reconciliación idempotente de reservas huérfanas por el nuevo líder.
4. Soportar precios distintos por evento en los archivos `.ini`, actualizar la cartelera a eventos reales de la fecha y mejorar la legibilidad de colores sobre el fondo oscuro de Ubuntu.
5. Documentar una guía operativa para la presentación, incluyendo el paso a paso para enviar peticiones NDJSON manuales en vivo durante la demo.

---

## 2. Prompts Utilizados

### Prompt 1 (failover en medio de una compra y 4 terminales en Linux)

```text
bueno, pasemos a la demo. quiero dejarla perfecta. que cambios o situaciones extra sugeris? tenemos alguna donde se quede una transaccion a medias, se caiga el lider, retome otro y la termine todo visualmente? me interesa que corran 4 terminales juntas, la demo en terminal, analytics, y los 2 mocks, registrando en consola qué sirven con exito o fallando y cuando se caen o levantan los mocks, igual eso ya se hace?
```

### Prompt 2 (modo tablero en analytics, Linux y pool de hilos en `cliente_carga`)

```text
dale, anda siempre limpiando, que sea todo lo mas visual posible en las 4 terminales. sobre todo en analytics, en vez de imprimir cada 1 segundo se podria hacer clear e imprimir asi no se juntan todas las impresiones? o que avance 1 vez por paso o si ocurrio algun cambio? me dice mi otro compañero que al ver que da algun problema la mac va a el preparar mejor su pc con linux para demostrar. podemos subir a 256 los hilos de cliente carga de nuevo? y las 4 terminales se abren en linux?
```

### Prompt 3 (cartelera actualizada y precios por evento)

```text
que uno de los eventos sea el reciente partido de FInal de Sudamericana Boca Juniors vs Mineiro. Podemos poner un precio por evento? y que no esten todos hardcodeados a $1000? esto en que afecta? los reportes diario y mensual no? como mostramos los reportes en la demo?
```

### Prompt 4 (contraste de colores en Ubuntu y segundo evento)

```text
esto tenemos ahora, quiero mejores colores, el gris no se lee, algo mas vivo y legible. todo se ve bien? que el Recital Rock sea Primavera Sound Buenos Aires, que se hace este domingo junto al de boca
```

### Prompt 5 (revisión contra requisitos del corrector, bugs visuales y guía de demo)

```text
hay un paso que tiene un enter fantasma? hace esos arreglitos a las demos que decis. tenemos una guia de demo en documento?
los mails a los que escriben las demos para mostrar serian @fi.uba.ar en realidad, corregilo
Error: the name PRECIO_ASIENTO_DEFAULT is defined multiple times ... no es motormutex el que usamos? podes añadir a la guia de demo una posible manera de mandar un json en medio de la demo para mostrar que anda todo nativo? en una seccion aparte.
```

---

## 3. Propuesta y Cambios Generados

1. **Estabilidad bajo alta concurrencia:**
   - `ServidorTcpAsync::servir`: adquisición del `Semaphore` **antes** de `accept()` para aplicar backpressure real en la cola TCP del kernel en lugar de descartar conexiones.
   - `ClienteCarga`: pool acotado de `MAX_HILOS_CLIENTE_CARGA = 256` workers con cursor `AtomicUsize` y barrera `(Mutex, Condvar)`, eliminando fallos por `RLIMIT_NPROC` con miles de clientes.
   - `ulimit -n 4096 2>/dev/null || true` en ambos scripts de demo.
2. **4 terminales automáticas y failover en vuelo:**
   - Soporte en `iniciar_en_terminal` para terminales gráficas de Linux (`gnome-terminal`, `konsole`, `xfce4-terminal`, `kitty`, `alacritty`, `xterm`) además de macOS.
   - Flag `--limpiar` en `src/bin/cliente_analytics.rs` para refrescar la pantalla como tablero en vivo.
   - Paso 6 de `scripts/demo.sh` actualizado: `mock_pagos --latencia-ms 2000`, compra en vuelo de `[195, 196]`, `kill -9` al líder a los `0.5 s` y reconciliación automática por el nuevo líder (`REINTENTO (Idempotente)` visible en `Mock Pagos`).
3. **Precios por evento y nueva cartelera:**
   - Campo `precio_asiento` en `Evento` y `ResumenEvento`, parseo opcional de `precio` en `[evento_N]` desde `ConfigRed`, caché de precios en `SesionCliente` y cálculo de recaudación diferenciada en analytics y `reporte_batch`.
   - Actualización de `config.ini`, `configs/cluster_2_nodos.ini` y `configs/cluster_5_nodos.ini`:
     - `evento_1`: `Final de Sudamericana - Boca Juniors vs Atlético Mineiro` (`precio = 50000`).
     - `evento_2`: `Primavera Sound Buenos Aires` (`precio = 35000`).
   - Inclusión de compra en `evento_2` dentro del Paso 1 de `scripts/demo.sh` y agregado del paso `reportes` (`reporte_batch` diario y mensual) en `scripts/demoMultiplesEventos.sh`.
4. **Colores de alto contraste y guía de presentación:**
   - Reemplazo del gris oscuro por cian brillante (`nota`), magenta claro (`▸` trazas), amarillo brillante (`$ cmd` y `▶ [ENTER]`), verde brillante (`✔`) y rojo brillante (`✘`).
   - Coloreado condicional con `std::io::stdout().is_terminal()` en `cliente_analytics`, `ServidorMockPagos` y `ServidorMockMail` (sin afectar salida en pipes ni tests).
   - Creación de `docs/desarrollo/08_guia_demo_presentacion.md` enlazada desde `docs/README.md`.

---

## 4. Correcciones, Validaciones y Mejoras Realizadas por los Alumnos

- **Validación visual en entorno real (Ubuntu GNOME):** Al probar la demo en 4 cuadrantes y compartir la captura de pantalla, se detectó que el gris `\033[90m` resultaba ilegible sobre el fondo violeta de GNOME Terminal y que las trazas asíncronas `▸` se pisaban con `▶ [ENTER para continuar]`; se corrigió la paleta completa y se agregó una pausa de `0.15 s` antes del prompt de `pausa()`.
- **Detección del "ENTER fantasma" en el Paso 1:** Al ejecutar la demo paso a paso se detectaron dos `pausa` consecutivas al final de `camino_feliz` cuando `ANALYTICS_EN_LINEA=0`; se condicionó la primera pausa a `ANALYTICS_EN_LINEA=1`.
- **Corrección de motor real en documentación:** La guía generada inicialmente mencionaba `MotorMpsc` en el Paso 4; el alumno verificó que `nodo_backend` instancia `MotorMutex` (envuelto en `MotorConWal`) y solicitó la corrección.
- **Corrección de import duplicado y correos institucionales:** Se detectó y eliminó un import duplicado de `PRECIO_ASIENTO_DEFAULT` en `tests/test_listar_eventos.rs` y se corrigió el dominio de los correos de la demo de `@fiuba.ar` a `@fi.uba.ar`.
- **Prueba de ejecución nativa sin hardcodeo:** El alumno cuestionó si la orquestación del script podía percibirse como hardcodeada y pidió incorporar en la guía un paso a paso listo para copiar y pegar que permite inyectar peticiones NDJSON arbitrarias en vivo durante cualquier pausa de la demo.
- **Decisión de entorno y concurrencia:** Tras evaluar límites de hilos en macOS frente a Linux, el equipo decidió presentar en Linux y restaurar el pool de `ClienteCarga` a `256` hilos simultáneos.
