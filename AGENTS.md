# Reglas del Proyecto - TP Programación Concurrente (FIUBA 2026 2C)

Este repositorio contiene el Trabajo Práctico de **Programación Concurrente
(FIUBA)** del equipo **BestEffort**. Todo agente de IA que asista en este
repositorio debe cumplir **estrictamente** con las siguientes restricciones
académicas y técnicas de la cátedra:

## 1. Restricciones Estrictas de Código (Innegociables)

- **Lenguaje y Compilador**: Rust en su última versión `stable`.
- **Prohibido `unsafe`**: No se permite ningún bloque `unsafe` en todo el
  repositorio.
- **Un Tipo de Dato por Archivo**: Cada `struct` o `enum` implementado **debe
  ubicarse en su propia unidad de compilación (archivo `.rs` independiente)**.
  No agrupar múltiples structs públicos/internos de dominio en un mismo archivo.
- **Crates Externos Permitidos**:
  - Biblioteca estándar (`std`).
  - `serde` en cualquiera de sus variantes (`serde`, `serde_json`,
    `serde_yaml`, etc.) — confirmado por la cátedra.
  - `rust-ini` para archivos de configuración `.ini` — confirmado por la
    cátedra.
  - Crates vistos explícitamente en las clases de la materia (consultar antes
    de agregar cualquier otro crate al `Cargo.toml`).
- **Calidad y Documentación**:
  - Cero warnings del compilador (`cargo check` / `cargo build`).
  - Cero warnings del linter (`cargo clippy -- -D warnings`).
  - Código formateado con `cargo fmt`.
  - **Todo** `struct`, `enum`, método y función debe tener documentación
    estándar de Rust (`///` o `//!`) válida para `cargo doc`.
  - Toda la documentación en Markdown debe cumplir estrictamente las reglas
    de `markdownlint` (cero warnings de `markdownlint-cli2`).
- **Entradas/Salidas y Procesos**:
  - Cada instancia de cada aplicación (nodos del servidor, clientes, mocks,
    procesos batch) debe ejecutarse en un **proceso independiente** por línea
    de comandos (CLI) en entorno Unix/Linux.
  - Toda comunicación e I/O debe ser vía **sockets TCP/UDP**, **consola
    (stdout/stdin)** o **archivos de texto (JSON, CSV, INI, logs)**. Prohibido
    usar GUIs o TUIs.

## 2. Metodología de Trabajo con IA (Rol del Agente)

- **Pensamiento Crítico y Comparación**: La cátedra evalúa el proceso de
  decisión y el dominio teórico. Antes de escribir código definitivo para un
  componente concurrente, el agente debe proponer **alternativas de diseño**
  (ej. Threads con `Arc<Mutex<T>>` / `RwLock` vs Canales MPSC vs Modelo de
  Actores vs Async), explicando pros, contras, riesgos de *deadlock*,
  *starvation* o *race conditions*.
- **Registro Obligatorio de Prompts**: Todo uso relevante de IA (diseño,
  generación de prototipos, debugging de concurrencia) debe quedar registrado
  en `docs/prompts/` detallando:
  1. El prompt utilizado.
  2. La propuesta o código base generado por la IA.
  3. **Las correcciones, validaciones y mejoras realizadas por los alumnos**
     (requisito excluyente de aprobación).
- Use la skill `.agents/skills/tp-concurrentes-assistant/SKILL.md` para auditar
  el código y documentar los prompts y experimentos para los Check-ins.
