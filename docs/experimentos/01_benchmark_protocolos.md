# Experimento #01: Comparativa de Protocolos (NDJSON vs Protobuf / gRPC)

> [!IMPORTANT]
> **Objetivo Académico:** Evaluar formalmente mediante métricas empíricas (latencia, throughput, ancho de banda y complejidad de código)
> la pertinencia de utilizar NDJSON (`serde_json`) frente a Protocol Buffers (`prost`) en el sistema distribuido de ticketing.

## 1. Métricas Obtenidas en Linux

| Escenario / Protocolo | Operaciones | Throughput | Latencia Promedio | Latencia p95 | Latencia p99 | Ancho de Banda |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| Serializar NDJSON | 50000 | 502645.97 ops/s | 1.02 µs | 1 µs | 2 µs | 28.76 MB/s |
| Serializar Protobuf | 50000 | 1777563.71 ops/s | 0.01 µs | 0 µs | 0 µs | 16.95 MB/s |
| Deserializar NDJSON | 50000 | 614560.23 ops/s | 1.01 µs | 1 µs | 1 µs | 2.34 MB/s |
| Deserializar Protobuf | 50000 | 2988159.12 ops/s | 0.00 µs | 0 µs | 0 µs | 11.40 MB/s |
| TCP Roundtrip NDJSON | 5000 | 59423.41 ops/s | 16.52 µs | 20 µs | 25 µs | 10.26 MB/s |
| TCP Roundtrip Protobuf | 5000 | 62218.68 ops/s | 15.56 µs | 19 µs | 23 µs | 4.03 MB/s |

## 2. Análisis Crítico de Resultados

- **Eficiencia de Ancho de Banda:** Protobuf reduce la carga útil en un **83.3%** (eliminando claves JSON repetidas como `transaccion_id` y formateo de texto).
- **Velocidad de Serialización y CPU:** Protobuf es sustancialmente más rápido al codificar y decodificar datos numéricos directamente en binario (varints) sin parseo de strings.
- **Overhead de Red TCP:** En roundtrip loopback sobre TCP, ambos protocolos alcanzan decenas de miles de ops/seg; sin embargo, la latencia de Protobuf es menor y más predecible.
- **Complejidad y Restricciones de Cátedra:**
  - NDJSON (`serde_json`) fue **autorizado explícitamente en Discord por la cátedra** y permite inspeccionar los paquetes con `nc`, `tcpdump` o logs legibles directamente en consola.
  - Implementar gRPC con Tonic añade dependencias complejas (`protoc` nativo o compilación C++ pesada con `cmake`).
  - **Decisión Justificada:** El equipo adopta **NDJSON sobre TCP** como protocolo primario para las comunicaciones del sistema por su balance ideal entre simplicidad operativa y legibilidad, con la certeza empírica de que el throughput supera con creces los requerimientos del estadio.
