---
name: tp-concurrentes-assistant
description: >-
  Asistente especializado para el TP de Programación Concurrente (FIUBA).
  Úsese cuando el usuario pida registrar/documentar prompts para la entrega,
  preparar un check-in, auditar las reglas estrictas de la cátedra (1 struct
  por archivo, cargo doc, cero unsafe, cero warnings de clippy), o diseñar y
  comparar prototipos concurrentes con métricas (uso de CPU, memoria, latencia
  y complejidad).
---

# Skill: Asistente del TP de Programación Concurrente (FIUBA)

Esta skill guía al agente para cumplir con los entregables académicos, técnicos
y metodológicos exigidos por la cátedra de Programación Concurrente.

## 1. Flujo para Documentar Prompts e Iteraciones con IA (`docs/prompts/`)

La cátedra exige entregar todos los prompts utilizados y **destacar
explícitamente qué corrigieron, descartaron o mejoraron los alumnos** sobre la
respuesta de la IA.

Cuando el usuario pida *"documentar este chat/prompt"* o al cerrar una sesión
de diseño/código importante:

1. Lee la plantilla en
   [00_template_registro_ia.md](../../../docs/prompts/00_template_registro_ia.md).
2. Crea un nuevo archivo numerado en `docs/prompts/NN_tema_tratado.md` (ej.
   `02_prototipo_sockets_threads_vs_async.md`).
3. Completa:
   - **Contexto y Objetivo**: Qué problema de concurrencia o distribución se
     buscaba resolver.
   - **Prompts Principales**: Transcripción o resumen fiel de los prompts
     enviados por los alumnos.
   - **Propuesta Inicial de la IA**: Resumen de lo que sugirió o generó la IA.
   - **Intervención y Correcciones del Equipo (CRÍTICO)**: Qué errores tenía el
     código/diseño de la IA, qué violaba las reglas de la cátedra (ej. varios
     structs en un archivo, bloqueos innecesarios, falta de manejo de
     desconexión de sockets) y cómo lo corrigieron los alumnos.
   - **Conclusión / Decisión Tomada**: Con qué diseño se quedaron y por qué.

## 2. Flujo para Diseñar Prototipos y Benchmarks Comparativos

El enunciado exige comparar opciones de arquitectura mediante **prototipos y
evaluación formal con métricas** (CPU, RAM, tiempo de respuesta, complejidad de
código).

Cuando el usuario quiera evaluar una decisión de arquitectura:

1. Plantea al menos **2 alternativas claras** fundamentadas en la teoría de la
   materia (ej. *Opción A: Thread-per-connection / ThreadPool con `std::net` y
   canales* vs *Opción B: Multiplexación / Async*).
2. Analiza teóricamente:
   - Posibilidad de *Deadlock* (las 4 condiciones de Coffman), *Starvation* y
     *Livelock*.
   - Contención de locks (granularidad fina vs gruesa).
   - Overhead de red (cantidad de mensajes $O(N)$ vs $O(N^2)$ en algoritmos
     distribuidos).
3. Propone un **experimento reproducible** en una carpeta o binario de
   benchmark que mida:
   - Tiempo de respuesta promedio y percentil 95/99 (latencia) y *throughput*
     (req/seg).
   - Uso máximo de memoria (RSS) y % de CPU (usando `/usr/bin/time -v` en Linux
     o scripts de monitoreo).
   - Complejidad del código (líneas de código, cantidad de estructuras de
     sincronización).
4. Registra la tabla comparativa en `docs/experimentos/` para mostrarla en el
   próximo Check-in.

## 3. Checklist de Auditoría de Código de la Cátedra

Antes de cualquier entrega o Check-in, verifica sobre el código fuente en Rust:

1. **Un struct/enum por archivo**: Verifica que ningún archivo `.rs` defina más
   de un `struct` o `enum`. Si un archivo tiene dos tipos de datos, sepáralos
   en módulos/archivos individuales y re-expórtalos en `mod.rs` o `lib.rs`.
2. **Cero `unsafe`**: Busca la palabra `unsafe` en `src/`. No debe existir
   ninguna ocurrencia.
3. **Documentación (`cargo doc`)**: Verifica que todos los `struct`, `enum`,
   campos públicos y funciones tengan comentarios `///`.
4. **Linters y Formato**:
   - Ejecuta `cargo fmt --check`
   - Ejecuta `cargo clippy --all-targets -- -D warnings`
   - Ejecuta `cargo test`
   - Ejecuta `cargo doc --no-deps` y verifica que no arroje warnings de
     documentación faltante.
   - Ejecuta `npx markdownlint-cli2 "**/*.md"` y verifica 0 errores.
     documentación faltante.
