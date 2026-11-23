# Guía Rápida para la Reunión 1 (Paso a Paso)

Este documento es una hoja de ruta ágil para coordinar la primera reunión de
equipo (duración estimada: 45-60 min). Cada paso resume los puntos a decidir y
enlaza a los documentos técnicos detallados en `docs/`.

---

## 1. Alineación Inicial (10 min): ¿Qué estamos construyendo?

- **Idea base**: Sistema de venta de entradas y control de acceso a estadios.
- **Flujos clave**:
  1. *Venta simultánea*: Miles de clientes pidiendo asientos del mismo evento.
  2. *Validación en molinete*: Chequeo ultrarrápido sin duplicación de entrada.
  3. *Llamadas a servicios lentos*: Pago y mail simulados por procesos mock.
- **Restricción central**: Todo se ejecuta en procesos CLI independientes
  comunicados por sockets TCP. Cero GUIs/TUIs.
- *Referencia completa*: [Resumen Ejecutivo](02_resumen_y_guia_reunion_1.md).

---

## 2. Decisiones de Diseño para el Check-in 1 (25 min)

Discutir y consensuar las siguientes 4 decisiones técnicas:

### A. Comunicación y Formato de Mensajes (Evaluación de Alternativas)

- **La observación del profesor**: En clase se remarcó que el texto JSON es
  *overkill* para sistemas de alto rendimiento por el overhead de parsing y red.
- **Comparación a prototipar con métricas**:
  - *Opción 1*: **NDJSON** (`serde_json`), muy rápido de depurar en consola.
  - *Opción 2*: **RPC Binario Ligero** (OpCode de 1 byte + longitud + payload
    binario con `std` o serialización binaria compacta vía `serde`).
- **Métricas a contrastar**: Bytes transmitidos en red, tiempo de parsing (CPU)
  y throughput de peticiones por segundo.
- *Referencia completa*:
  [Protocolo y Mensajes](../diseno/02_especificacion_componentes_y_mocks.md#3-protocolo-de-comunicacion-sobre-sockets-tcp).

### B. Concurrencia de Reserva (El Problema de los 2 Pasos)

- **Pregunta clave**: ¿Cómo cobramos en el Mock de Pagos sin bloquear el resto
  de los asientos del evento?
- **Propuesta**: *Reserva en 2 Fases con TTL*:
  1. Adquirir lock del evento por microsegundos $\rightarrow$ pasar asientos a
     `Reservado` con timestamp de expiración $\rightarrow$ liberar lock.
  2. Hablar por socket con Mock de Pagos (fuera del lock).
  3. Si aprueba $\rightarrow$ pasar a `Vendido`. Si falla o expira $\rightarrow$
     volver a `Libre`.
- *Referencia completa*:
  [Decisión 1: Consistencia y Transaccionalidad](../diseno/01_arquitectura_y_decisiones_diseno.md#decision-1-consistencia-transaccionalidad-y-reserva-de-asientos).

### C. Estrategia de Prototipos a Comparar (Requisito de Cátedra)

- La cátedra exige comparar alternativas con métricas (CPU, RAM, latencia).
- **Par a comparar para el primer avance**:
  - *Opción A*: Hilos de SO (`std::thread`) + `Arc<RwLock<Evento>>`.
  - *Opción B*: Canales / Actores (`std::sync::mpsc`) con hilo dueño de evento.
- *Referencia completa*:
  [Métricas y Evaluación Formal](03_metodologia_ia_y_experimentos.md#3-como-hacer-las-pruebas-de-carga-y-tomar-metricas-formales).

### D. Algoritmo para "Sugerir N"

- Confirmado por la cátedra en Discord: el cliente pide *"Sugerir N"* asientos
  para un evento (sin asiento de referencia).
- **Criterio**: Buscar rachas de $N$ asientos contiguos en una misma fila; si no
  hay $N$ consecutivos, devolver los $N$ más cercanos disponibles.
- *Referencia completa*:
  [Decisión 2: Sugerir Asientos](../diseno/01_arquitectura_y_decisiones_diseno.md#decision-2-algoritmo-para-sugerir-n-asientos-contiguos).

---

## 3. División de Tareas para el Check-in 1 (15 min)

El Check-in 1 es en 3 días. El objetivo es mostrar arquitectura clara,
experimentos y una demo funcional en consola.

- **Integrante 1 (Mocks y Protocolo)**:
  - Crear estructura base de structs del protocolo (1 struct/enum por archivo).
  - Implementar binarios `mock_pagos` y `mock_mail` (lectura TCP, impresión en
    consola, simulación de fallas y log para reportes batch).
  - Ejecutar el benchmark comparativo RPC Binario vs NDJSON.
  - *Guía de implementación*:
    [Plan Integrante 1](04_plan_implementacion_integrante_1.md).
- **Integrante 2 (Core de Concurrencia y Benchmark)**:
  - Implementar la lógica del `Evento` y `Asiento` con reserva en 2 fases y
    búsqueda contigua de "Sugerir N".
  - Montar mini-experimento comparativo de contención (ej. `RwLock` vs `mpsc`).
- **Integrante 3 (Servidor TCP y Cliente de Carga)**:
  - Implementar esqueleto del `nodo_backend` atendiendo sockets TCP.
  - Implementar `cliente_ventas` capaz de disparar clientes concurrentes que
    compitan por los mismos asientos, demostrando cero sobreventas.

*Referencia de tareas*:
[Planificación del Check-in](02_resumen_y_guia_reunion_1.md#4-agenda-paso-a-paso-para-la-reunion-de-hoy-60-a-90-min).

---

## 4. Registro de Uso de IA y Cierre (5 min)

- Recordar registrar cualquier prompt relevante en `docs/prompts/`.
- Usar la plantilla [00_template_registro_ia.md](prompts/00_template_registro_ia.md)
  para documentar siempre las correcciones humanas aportadas a las respuestas.
