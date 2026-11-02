# Registro de IA #01 - Análisis Inicial, Protocolos y Concurrencia

- **Fecha**: 2026-11-01 / 2026-11-02
- **Integrante(s)**: Equipo BestEffort
- **Componente / Decisión**: Análisis de requerimientos, selección de protocolos
  (gRPC/Tonic vs NDJSON), diseño de mocks externos y comparativa de concurrencia
  (Mutex vs Canales vs Actores).
- **Modelo / Herramienta utilizada**: Antigravity

---

## 1. Contexto y Objetivo de la Consulta

De cara a la primera reunión de equipo y al primer Check-in, se estructuró el
análisis del enunciado, incorporando las aclaraciones de los docentes en
Discord (`Sugerir N`, uso de `serde` y `rust-ini`). Además, se abordó la
observación de clase sobre la necesidad de optimizar memoria, CPU y ancho de
banda frente al uso indiscriminado de JSON en sistemas concurrentes.

Los objetivos principales fueron:

1. Desglosar los requerimientos funcionales y no funcionales del TP (venta en 2
   fases, molinetes y reportes batch).
2. Evaluar el protocolo de comunicación, contrastando **gRPC con Protobuf
   (`tonic` + `prost`)** frente a **NDJSON (`serde_json`)** sobre TCP nativo,
   para justificar empíricamente con métricas de red y serialización.
3. Diseñar una arquitectura desacoplada mediante un trait (`MotorReserva`) para
   comparar 3 motores concurrentes (**Mutex**, **Canales/MPSC** y **Actores**)
   particionando el estado en 1 hilo/actor por evento.
4. Establecer pautas para que los mocks externos (`mock_pagos` y `mock_mail`)
   simulen latencia, fallas e idempotencia sin contaminar la sincronización en
   memoria.

---

## 2. Prompts Utilizados

### Prompt 1 (Kickoff General del Enunciado)

```text
Buenas, tengo que reunirme en casi 5 horas con mis compañeros de la facultad
para empezar este tp de la materia programacion concurrente, ahora te paso el
link de la catedra y el enunciado completo y la idea seria charlar, que me
resumas sencillo el tp (que es una idea simple pero que hay que resolver desde
el buen diseño concurrente y de computacion distribuida), paso a paso,
necesidades, puntos de diseño a hablar, que me resumas el enunciado y lo
importante, los mockers que vamos a necesitas y demas, y luego que me escribas
un md en una carpeta /docs con todo lo necesario para arrancar a discutir el
diseño y como empezar a encarar el tp. tambien que me ayudes a idear como
guardar prompts o hacer chats que cumplan el requisito de archivar y documentar
prompts e idas y vueltas con la ia. en la catedra se hablo al respecto y la
idea es charlar con la ia las posibilidades concurrentes, pros y contras y
demas e ir probando y tomando estadisticas para de forma inteligente y practica
tomemos decisiones, no solo poner a trabajar a la ia. es muy jodido o mas facil
de lo que parece todo esto? que debo saber para arrancar y discutir el diseño
con mis compañeros? que recomendas? la idea es que los servicios externos sean
programas muy sencillos que impriman en terminal resultados o errores al
recibir mensajes, no cosas complejas. la app debe preferentemente comunicarse
con sockets de rust. la idea es no usar practicamente ningun crate externo
salvo los totalmente necesarios para concurrencia o cosas muy puntuales, te
adjunto algunas decisiones del profe a cargo. tenemos el primer check in en
unos 3 dias, nos dijeron que debemos llevar alguna idea armada con decisiones
de diseño tomadas seria suficiente, pero me gustaria poder correr algun
programa basico para ese momento asi podemos mostrar buen avance y no ir con
las manos vacias.
[Adjuntos: Enunciado completo + 3 capturas de Discord con definiciones de
docentes sobre "Sugerir N", Check-ins y crates serde / rust-ini]
```

### Prompt 2 (Evaluación de gRPC y Crates en Rust)

```text
¿Me explicas sencillamente los protocolos RCP y GRCP y cómo pueden sustituir
a un JSON, por ejemplo, en una aplicación, qué tan maleables son, si son
fáciles de implementar en Rust y algún otro detalle interesante? En Rust
Tonic es el único crate o es el mejor o es el estándar.
```

### Prompt 3 (Estrategia de Concurrencia, Mocks y Benchmarks)

```text
Para un sistema de ticketing reservando y vendiendo asientos sin condiciones
de carrera y enviando mails y procesando pagos con servicios mock, tomando
métricas de distintos tipos de programación concurrente para resolver el mismo
problema y así justificar decisiones de diseño: ¿Mejor grpc y actores o canales
o mutex? Con actores usaríamos Actix que nos lo dieron en clase. Para grpc el
profesor en una clase dio a entender que hay que ser buenos programadores y
hacer buen uso de memoria, espacio y ancho de banda y que por lo general usar
json para todo no es ideal. Tal vez probar los 3 con test de 100s, 1000s y
100000s de llamados puede ser un benchmark interesante. Múltiples shows a la
vez con múltiples asientos. Pensamos 1 thread/actor por evento.
```

---

## 3. Resumen de la Respuesta de la IA

1. **Desglose de Arquitectura y Negocio:**
   - Estructuración en 3 momentos clave: venta concurrente, molinetes y reportes
     batch.
   - Definición de los servicios externos mock desacoplados por socket TCP.
2. **Protocolo y Serialización (Tonic vs NDJSON):**
   - Se validó que **Tonic** (`tokio` + `prost`) es el estándar indiscutido en
     Rust para gRPC, ofreciendo ahorro de ancho de banda y menor costo de CPU
     al serializar mediante tags binarios frente a strings JSON.
   - Se propuso mantener una línea base NDJSON con `serde_json` para realizar
     el benchmark comparativo de métricas.
3. **Modelo Concurrente (1 Worker/Actor por Evento):**
   - Se validó el particionado por `EventoId`: elimina la contención artificial
     entre shows distintos y focaliza el estrés en la contención intra-evento.
   - Se diseñó la interfaz común mediante el trait `MotorReserva` para enchufar
     los 3 motores sin acoplar la capa de transporte.
4. **Manejo de Operaciones Lentas (Reserva en 2 Fases):**
   - Evitar retener bloqueos o buzones durante I/O de red. El motor reserva en
     memoria en nanosegundos (reserva temporal) y delega el cobro al mock de
     pagos fuera de la sección crítica.

---

## 4. Análisis Crítico, Errores y Correcciones del Equipo

- **Alcance y pragmatismo:** Implementar gRPC no debe desplazar el foco central
  de la materia (concurrencia y tolerancia a fallos). Si gRPC añade excesiva
  fricción con `build.rs`, mantenemos la línea base NDJSON con `serde_json`
  (autorizado expresamente en Discord) para contrastar los resultados.
- **Riesgo metodológico en benchmarks:** Si el mock de pagos simula latencia
  (50 ms) y el motor espera sincrónicamente dentro del lock, todos los motores
  reportarían un throughput idéntico y plano (~20 req/s por hilo). Se corrigió
  imponiendo la **reserva en 2 fases con TTL**: la exclusión mutua es
  instantánea; el cobro y mail corren en tareas asíncronas separadas.
- **Cumplimiento estricto de lineamientos:** Se descartaron sugerencias de la
  IA que agrupaban múltiples structs en un mismo archivo, asegurando el
  principio de **un único `struct` o `enum` por archivo `.rs`**, cero bloques
  `unsafe` y documentación estándar con `///`.

---

## 5. Conclusión y Archivos Relacionados

- **Protocolo:** Comparativa formal entre **Tonic (gRPC + Protobuf)** y
  **TCP + NDJSON (`serde_json`)** midiendo bytes transferidos y tiempo de CPU.
- **Concurrencia:** Evaluación empírica de 3 motores (**Mutex**, **Canales
  MPSC** y **Actores**) con 1 hilo/actor por evento.
- **Archivos generados en esta etapa:**
  - `docs/00_guia_rapida_reunion_1.md`
  - `docs/01_resumen_y_guia_reunion_1.md`
  - `docs/02_arquitectura_y_decisiones_diseno.md`
  - `docs/03_especificacion_componentes_y_mocks.md`
  - `docs/04_metodologia_ia_y_experimentos.md`
  - `docs/05_protocolo_y_mocking_integrante1.md`
  - `docs/06_guia_concurrencia_benchmarks_integrante2.md`
  - `docs/prompts/00_template_registro_ia.md`
  - `docs/prompts/01_kickoff_analisis_inicial.md`
