# Registro de IA #01 - Análisis Inicial del Enunciado y Decisiones de Diseño

- **Fecha**: 2026-11-01
- **Integrante(s)**: Equipo BestEffort
- **Componente / Decisión**: Kickoff general, análisis de requerimientos, diseño
  de Mocks y metodología de evaluación de prototipos.
- **Modelo / Herramienta utilizada**: Antigravity

---

## 1. Contexto y Objetivo de la Consulta

Antes de la primera reunión de equipo y de cara al primer Check-in, buscamos
estructurar el análisis del enunciado del TP, incorporar las aclaraciones de los
docentes en Discord (`Sugerir N`, uso de `serde` en cualquiera de sus variantes
y `rust-ini`) y definir el conjunto de decisiones arquitectónicas y prototipos
concurrentes que vamos a evaluar y medir.

---

## 2. Prompt Utilizado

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

---

## 3. Resumen de la Respuesta / Propuesta de la IA

La IA estructuró la documentación inicial del proyecto en la carpeta `docs/`:

1. Desglosó el problema en 3 flujos principales (Venta concurrente en 2 fases,
   Validación de ingresos en molinetes y Monitoreo/Procesos Batch).
2. Identificó las 7 decisiones de arquitectura a prototipar y medir
   (Sincronización en memoria `RwLock` vs `Mutex` por fila vs Canales/Actores,
   algoritmo de sugerencia de $N$ asientos contiguos, replicación Líder-Seguidor
   vs Particionado por evento, Hilos vs Async en sockets, Analytics y Batch).
3. Diseñó la especificación de los binarios independientes y los servidores de
   mocking (`mock_pagos` y `mock_mail`) usando TCP + NDJSON (`serde_json`).
4. Configuró las reglas del repositorio (`AGENTS.md`) y una skill agéntica
   (`.agents/skills/tp-concurrentes-assistant/SKILL.md`) para asegurar el
   cumplimiento estricto de las restricciones de la cátedra.

---

## 4. Análisis Crítico y Validaciones de los Alumnos

- **Restricciones de crates y simplicidad**: Se acotó explícitamente el alcance
  para que los servicios externos (`mock_pagos` y `mock_mail`) no tengan lógica
  innecesaria sino que actúen como servidores de sockets simples que imprimen
  resultados/errores en terminal, guardan logs para los procesos batch y simulan
  demoras o rechazos.
- **Incorporación de definiciones de la cátedra**: Se fijó en las reglas del
  proyecto que el mensaje de sugerencia sea simplemente `"Sugerir N"` (sin
  asiento de referencia) y que los únicos crates de parseo externos habilitados
  por ahora sean `serde` (en sus variantes) y `rust-ini`, manteniendo la regla
  estricta de **1 tipo de dato (`struct`/`enum`) por archivo fuente**.
- **Reflexión sobre RPC vs JSON y Modelo de Actores**: A partir del comentario
  del profesor sobre el overhead de JSON, se incorporó la evaluación de un
  protocolo RPC binario compacto (OpCode + Length + Payload) para contrastar con
  NDJSON, y se acordó evaluar el Modelo de Actores con canales `mpsc` frente a
  bloqueos con `RwLock`.
- **Validación de formato y calidad documental**: Se exigió el cumplimiento
  estricto de reglas de linting de Markdown (`markdownlint`) en todos los
  documentos del proyecto.
- **Próximo paso de validación en equipo**: En la reunión de hoy el grupo
  revisará las alternativas propuestas en
  `docs/02_arquitectura_y_decisiones_diseno.md` para elegir qué dos prototipos
  de concurrencia construiremos primero para medir y presentar en el Check-in 1.

---

## 5. Conclusión y Archivos Relacionados

- **Archivos generados**:
  - `AGENTS.md`
  - `.agents/skills/tp-concurrentes-assistant/SKILL.md`
  - `docs/01_resumen_y_guia_reunion_1.md`
  - `docs/02_arquitectura_y_decisiones_diseno.md`
  - `docs/03_especificacion_componentes_y_mocks.md`
  - `docs/04_metodologia_ia_y_experimentos.md`
  - `docs/prompts/00_template_registro_ia.md`
