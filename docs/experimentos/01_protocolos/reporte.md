# Experimento #01: Comparativa de Protocolos (NDJSON vs Protobuf sobre TCP)

- **Fecha de ejecución:** 2026-11
- **Componentes involucrados:** `src/protocolo/`, `src/benchmark/`, `src/bin/benchmark_protocolo.rs`
- **Dataset crudo:** [`datos_crudos.csv`](./datos_crudos.csv)

---

## 1. Objetivo y Preguntas de Diseño

En el diseño inicial del sistema distribuido de ticketing, se debatió si el uso de JSON (`NDJSON`) penalizaría el rendimiento debido al costo de parsear strings frente a un protocolo binario compilado como Protocol Buffers (`Protobuf`).

Este experimento busca responder con métricas empíricas:

1. **¿Cuánto cuesta realmente serializar y deserializar JSON vs Protobuf en CPU pura?**
2. **¿Existe una penalización apreciable de latencia al enviar tramas por sockets TCP reales en red local?**
3. **¿Qué sucede cuando la carga útil supera el tamaño máximo de paquete de red (MTU de 1.500 bytes)?**
4. **¿Cómo impacta la latencia física de red (emulación WAN / Pumba / `tc netem`) en la brecha entre ambos formatos?**

### Fin Práctico para el TP

- **Decisión de clientes (Ventas y Molinetes):** Determinar si se justifica la complejidad de gRPC/Protobuf para terminales de venta y accesos, o si NDJSON ofrece suficiente margen de rendimiento con las ventajas de auditabilidad en texto plano (`nc`, `curl`, logs `.jsonl`).
- **Decisión de cluster (Sincronización Líder-Réplicas):** Evaluar si la transferencia masiva de estados de eventos (cientos de butacas) exige un protocolo binario para evitar la fragmentación de paquetes.

---

## 2. Dimensiones Evaluadas y Metodología

El benchmark se ejecuta en un proceso independiente mediante el binario [`src/bin/benchmark_protocolo.rs`](../../../src/bin/benchmark_protocolo.rs), midiendo percentiles estadísticos reales (p50, p95, p99), throughput y ancho de banda en 4 escenarios:

1. **CPU en memoria (50.000 ops):** Serialización y deserialización de estructuras de reserva sin I/O de red.
2. **Roundtrip TCP estándar (5.000 ops):** Cliente y servidor TCP en loopback intercambiando solicitudes típicas de reserva (4 asientos, ~60 B en JSON vs ~10 B en Protobuf). Ambas caben holgadamente en un único paquete Ethernet (MTU 1.500 B).
3. **Roundtrip TCP con carga masiva (5.000 ops):** Reserva simultánea de 450 asientos. En NDJSON la trama pesa **~1.736 bytes** (excede el MTU y se fragmenta en 2+ paquetes TCP/IP); en Protobuf pesa **~780 bytes** (viaja en un único paquete).
4. **Roundtrip TCP con latencia emulada:** Introducción de retardo artificial en el socket para simular enlaces WAN o inter-servidor.

Los resultados numéricos exactos de cada corrida se registran en [`datos_crudos.csv`](./datos_crudos.csv).

---

## 3. Reproducibilidad

Para reproducir las pruebas y actualizar el archivo CSV con nuevas muestras:

```bash
# Corrida estándar + evaluación de carga masiva (> 1500 B MTU)
cargo run --bin benchmark_protocolo -- --incluir-masivo

# Corrida simulando 10 ms de latencia física de red
cargo run --bin benchmark_protocolo -- --incluir-masivo --latencia-ms 10

# Consultar todas las opciones disponibles
cargo run --bin benchmark_protocolo -- --ayuda
```

---

## 4. Análisis Crítico de Resultados

De las mediciones registradas en el dataset se extraen tres conclusiones fundamentales:

### A. En memoria pura, Protobuf es más rápido pero JSON es insignificante

Protobuf duplica la velocidad de decodificación en CPU (utiliza enteros de longitud variable *varints* sin validación de sintaxis textual). Sin embargo, deserializar una reserva en NDJSON toma **~1.03 microsegundos** (~580.000 ops/seg en un solo núcleo). A la escala de un estadio de 50.000 personas, procesar todas las compras tomaría menos de **0.06 segundos de CPU**. El formato en sí mismo no representa un cuello de botella computable.

### B. En red local con tramas estándar, empatan en latencia

Tanto la trama NDJSON (60 B) como la de Protobuf (10 B) son menores al MTU de Ethernet (1.500 B). Ambas se despachan en **un único paquete TCP**. Por ende, ambas experimentan exactamente el mismo tiempo de ida y vuelta: **~16 a 17 µs de latencia promedio y más de 57.000 operaciones por segundo**.

### C. La ventaja de Protobuf aparece únicamente al quebrar el MTU

En la prueba masiva (450 asientos), NDJSON superó los 1.500 bytes y obligó al kernel a fragmentar el mensaje en múltiples tramas IP, bajando el throughput a **~10.500 ops/s (93 µs)**. Protobuf, al mantenerse en 780 bytes, conservó **~25.800 ops/s (38 µs)**.

### D. La latencia física absorbe las diferencias de CPU

Al emular una red distribuida con latencia (10 ms), el tiempo de ida y vuelta en la red domina el 99.98% de la transacción: ambos protocolos rinden idéntico (~98.6 ops/s y 10.14 ms). Los microsegundos ahorrados por Protobuf en CPU quedan totalmente diluidos por la física del enlace.

---

## 5. Decisión de Arquitectura Adoptada

1. **Protocolo canónico:** Se adopta **NDJSON sobre sockets TCP crudos** como protocolo oficial del sistema para la atención de clientes y molinetes.
   - Rendimiento ampliamente superior a la demanda máxima del recinto (57.000 ops/s frente a una demanda pico estimada de < 200 ops/s).
   - Trazabilidad y facilidad de depuración directa mediante herramientas estándar de consola Unix (`nc`, `cat`) y persistencia directa en logs de auditoría sin necesidad de decodificadores binarios.
2. **Estado de Protobuf:** El submódulo `src/protocolo/proto/` queda deprecado para la interacción habitual y se preserva desacoplado como referencia técnica para sincronización masiva entre réplicas en caso de que el cluster requiera replicar el mapa completo de butacas en un único mensaje.
