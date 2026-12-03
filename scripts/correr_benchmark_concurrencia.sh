#!/usr/bin/env bash
# Corre el benchmark de concurrencia (MotorMutex, MotorMpsc, MotorDesacoplado y la referencia) y lo resume.
#
# Cada corrida es un proceso aparte (`benchmark_concurrencia`) envuelto en `/usr/bin/time -v`.
# Los datos crudos quedan en un CSV (una fila por corrida) y el resumen con promedio,
# mediana, mínimo, máximo y desviación estándar, en un Markdown junto al CSV.
#
# Uso:
#   scripts/correr_benchmark_concurrencia.sh todo
#   scripts/correr_benchmark_concurrencia.sh rapido
#   scripts/correr_benchmark_concurrencia.sh una VARIANTE ESCENARIO HILOS LLAMADAS
#   scripts/correr_benchmark_concurrencia.sh resumir ARCHIVO.csv
#
# Variables de entorno (opcionales):
#   REPETICIONES  repeticiones por combinación (todo y una: 5; rapido: 3)
#   VARIANTES     motores concurrentes a medir (por omisión "mutex mpsc desacoplado")
#   HILOS         hilos a probar en "todo" (por omisión "1 4 16 64")
#   LLAMADAS      cantidades de llamadas en "todo" (por omisión "100 1000 100000")
#   SALIDA        carpeta donde se guardan el CSV y el resumen

set -euo pipefail

RAIZ="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
BENCH="$RAIZ/target/release/benchmark_concurrencia"
RESUMIR="$RAIZ/target/release/resumir_benchmark"

uso() {
    sed -n '2,20p' "${BASH_SOURCE[0]}" | sed 's/^# \{0,1\}//'
}

fallar() {
    echo "error: $*" >&2
    exit 1
}

# Verifica las herramientas y compila los binarios en modo release.
preparar() {
    [ -x /usr/bin/time ] || fallar "falta /usr/bin/time (en Ubuntu: sudo apt install time)"
    command -v cargo >/dev/null || fallar "falta cargo"
    echo "==> Compilando en modo release..."
    (cd "$RAIZ" && cargo build --release --quiet \
        --bin benchmark_concurrencia --bin resumir_benchmark)
}

# Imprime las combinaciones a medir, una por línea: "variante escenario hilos llamadas".
# La referencia es de un solo hilo, así que solo se mide con 1.
combinaciones() {
    local escenario llamadas variante hilos
    local variantes="${VARIANTES:-mutex mpsc desacoplado}"
    for escenario in e1 e2; do
        for llamadas in $LLAMADAS; do
            echo "referencia $escenario 1 $llamadas"
            for variante in $variantes; do
                for hilos in $HILOS; do
                    echo "$variante $escenario $hilos $llamadas"
                done
            done
        done
    done
}

# Mide una corrida y agrega su fila al CSV: la semilla es el número de repetición.
# Argumentos: variante escenario hilos llamadas repeticion archivo
correr_una_vez() {
    local variante="$1" escenario="$2" hilos="$3" llamadas="$4" repeticion="$5" archivo="$6"
    local tiempo errores salida rss usuario sistema cpu
    tiempo="$(mktemp)"
    errores="$(mktemp)"

    if ! salida="$(/usr/bin/time -v -o "$tiempo" "$BENCH" \
        --variante "$variante" --escenario "$escenario" \
        --hilos "$hilos" --llamadas "$llamadas" --semilla "$repeticion" 2>"$errores")"; then
        echo "error: falló la corrida $variante $escenario hilos=$hilos llamadas=$llamadas" \
            "repeticion=$repeticion" >&2
        cat "$errores" >&2
        rm -f "$tiempo" "$errores"
        exit 1
    fi

    rss="$(awk -F': ' '/Maximum resident set size/ {print $2}' "$tiempo")"
    usuario="$(awk -F': ' '/User time \(seconds\)/ {print $2}' "$tiempo")"
    sistema="$(awk -F': ' '/System time \(seconds\)/ {print $2}' "$tiempo")"
    cpu="$(awk -v u="$usuario" -v s="$sistema" 'BEGIN {printf "%.3f", u + s}')"
    echo "$repeticion,$salida,$rss,$cpu" >>"$archivo"
    rm -f "$tiempo" "$errores"
}

# Mide todas las combinaciones de la entrada estándar, REPETICIONES veces cada una.
# Argumento: archivo CSV de salida.
medir() {
    local archivo="$1" total=0 hecho=0 variante escenario hilos llamadas repeticion lista
    lista="$(cat)"
    total=$(($(echo "$lista" | wc -l) * REPETICIONES))

    echo "rep,$("$BENCH" --encabezado),rss_proceso_kb,cpu_proceso_s" >"$archivo"
    while read -r variante escenario hilos llamadas; do
        for ((repeticion = 1; repeticion <= REPETICIONES; repeticion++)); do
            hecho=$((hecho + 1))
            printf '[%d/%d] %s %s hilos=%s llamadas=%s rep=%s\n' "$hecho" "$total" \
                "$variante" "$escenario" "$hilos" "$llamadas" "$repeticion"
            correr_una_vez "$variante" "$escenario" "$hilos" "$llamadas" "$repeticion" "$archivo"
        done
    done <<<"$lista"
}

# Resume un CSV en un Markdown junto a él y devuelve la ruta del Markdown por la salida estándar.
resumir() {
    local csv="$1" resumen="${1%.csv}_resumen.md"
    "$RESUMIR" "$csv" "$resumen"
    echo "$resumen"
}

# Carpeta de salida y nombre del CSV de una tanda. Argumento: carpeta por omisión.
nuevo_csv() {
    local carpeta="${SALIDA:-$1}"
    mkdir -p "$carpeta"
    echo "$carpeta/benchmark_concurrencia_$(date +%Y%m%d_%H%M%S).csv"
}

modo="${1:-}"
case "$modo" in
todo)
    REPETICIONES="${REPETICIONES:-5}"
    HILOS="${HILOS:-1 4 16 64}"
    LLAMADAS="${LLAMADAS:-100 1000 100000}"
    preparar
    csv="$(nuevo_csv "$RAIZ/docs/experimentos/02_concurrencia")"
    combinaciones | medir "$csv"
    resumen="$(resumir "$csv")"
    echo "==> Datos crudos: $csv"
    echo "==> Resumen:      $resumen"
    ;;
rapido)
    REPETICIONES="${REPETICIONES:-3}"
    HILOS="4"
    LLAMADAS="1000 100000"
    preparar
    csv="$(nuevo_csv "$RAIZ/target/benchmark_concurrencia")"
    combinaciones | medir "$csv"
    resumen="$(resumir "$csv")"
    cat "$resumen"
    echo "==> Datos crudos: $csv"
    ;;
una)
    [ "$#" -eq 5 ] || fallar "uso: $0 una VARIANTE ESCENARIO HILOS LLAMADAS"
    REPETICIONES="${REPETICIONES:-5}"
    preparar
    csv="$(nuevo_csv "$RAIZ/target/benchmark_concurrencia")"
    echo "$2 $3 $4 $5" | medir "$csv"
    resumen="$(resumir "$csv")"
    cat "$resumen"
    echo "==> Datos crudos: $csv"
    ;;
resumir)
    [ "$#" -eq 2 ] || fallar "uso: $0 resumir ARCHIVO.csv"
    [ -f "$2" ] || fallar "no existe el archivo $2"
    preparar
    resumen="$(resumir "$2")"
    echo "==> Resumen: $resumen"
    ;;
-h | --help | ayuda | "")
    uso
    ;;
*)
    fallar "modo desconocido: $modo (probá: todo, rapido, una, resumir)"
    ;;
esac
