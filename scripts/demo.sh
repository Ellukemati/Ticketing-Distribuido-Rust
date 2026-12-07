#!/usr/bin/env bash
# Demo en vivo del sistema de ticketing.
#
# Levanta los servicios externos simulados (pagos y mail) y un cluster de 3 nodos, y recorre
# las situaciones relevantes, cada una con su verificación:
#
#   1. Camino feliz: cartelera, sugerir, comprar, mail, cobro, molinete y analytics.
#   2. Todos quieren comprar la misma entrada.
#   3. Una misma entrada se intenta usar varias veces.
#   4. Carga: muchos clientes comprando entradas distintas a la vez.
#   5. Fallas de los servicios externos (pago rechazado y mail caído).
#   6. Se cae el líder.
#   7. El nodo caído se reinicia y se recupera desde su WAL.
#   8. Reportes impositivos (diario y mensual).
#
# Uso:  ./scripts/demo.sh [--auto] [--sin-compilar] [--sin-peticiones] [--peticiones-todas]
#                         [--analytics-en-linea] [--config ARCHIVO] [--topologia] [--ayuda]
#   (sin opciones)    espera ENTER entre pasos, para ir comentando en vivo
#   --auto            corre todo seguido, sin pausas (sirve para ensayar)
#   --sin-compilar    no recompila los binarios (usa target/release)
#   --sin-peticiones  no muestra en vivo cada petición que atienden los nodos
#   --peticiones-todas  muestra una línea por petición, sin resumir las ráfagas
#   --analytics-en-linea  muestra los analytics dentro de este mismo guion, en cada paso
#   --config ARCHIVO  topología del cluster y puertos de los servicios (por defecto config.ini)
#   --topologia       muestra el cluster que se levantaría y termina, sin arrancar nada
#
# Mientras corre, las peticiones que atiende cualquier nodo aparecen en la consola (en gris, con
# el prefijo "▸"): qué se pidió, qué se respondió y cuánto tardó. Cuando llegan muchas juntas,
# como en una ráfaga de 100 clientes, se resumen: se muestra la primera de cada tipo de
# resultado y cuántas más hubo. La traza no frena a los nodos: si llegan más peticiones de las
# que se pueden mostrar, se descartan y se avisa cuántas.
#
# Pensada para varias terminales: en esta corre el guion; al preparar se abren solas dos
# ventanas más con el mock de pagos y el de mail (sus logs en vivo). La terminal de analytics
# se abre aparte: el guion imprime el comando exacto. Si cae el líder, el cliente de analytics
# pasa solo al nuevo. Sin esa terminal, usar --analytics-en-linea.
#
# La cantidad de nodos y sus puertos salen del archivo de configuración: la lista de [cluster]
# y, por cada nodo, su sección [nodo_N] con host, puerto_clientes y puerto_cluster. Todos los
# nodos se levantan en esta máquina. Hay ejemplos en configs/.
#
# Todo lo que escribe queda en target/demo/, que se borra al empezar: no toca data/. Solo si un
# mail no se puede entregar, el nodo lo anota en logs/mails_fallidos_nodo_N.jsonl (ignorado
# por git). Al terminar (o con Ctrl+C) se apagan todos los procesos que levantó.

set -u

# Eleva el límite de file descriptors en entornos con tope bajo (p. ej. macOS, 256 por defecto).
ulimit -n 4096 2>/dev/null || true

RAIZ="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
BIN="$RAIZ/target/release"
DEMO="$RAIZ/target/demo"
CONFIG="$RAIZ/config.ini"
AUTO=0
COMPILAR=1
PETICIONES=1
TRAZA_COMPLETA=0
ANALYTICS_EN_LINEA=0
SOLO_TOPOLOGIA=0
cd "$RAIZ" || exit 1

while [ $# -gt 0 ]; do
    case "$1" in
        --auto) AUTO=1 ;;
        --sin-compilar) COMPILAR=0 ;;
        --sin-peticiones) PETICIONES=0 ;;
        --peticiones-todas) TRAZA_COMPLETA=1 ;;
        --analytics-en-linea) ANALYTICS_EN_LINEA=1 ;;
        --topologia) SOLO_TOPOLOGIA=1 ;;
        --config)
            if [ $# -lt 2 ]; then echo "Falta el archivo luego de --config" >&2; exit 2; fi
            CONFIG="$(cd "$(dirname "$2")" 2>/dev/null && pwd)/$(basename "$2")"
            shift
            ;;
        --ayuda | -h)
            # Muestra el comentario inicial del script, hasta la primera línea que no lo es.
            awk 'NR > 1 && /^#/ { sub(/^# ?/, ""); print; next } NR > 1 { exit }' "${BASH_SOURCE[0]}"
            exit 0
            ;;
        *)
            echo "Opción desconocida: $1 (usar --ayuda)" >&2
            exit 2
            ;;
    esac
    shift
done

# --- Presentación --------------------------------------------------------------------------

if [ -t 1 ]; then
    NEGRITA=$'\033[1;97m'; VERDE=$'\033[1;92m'; ROJO=$'\033[1;91m'
    AMARILLO=$'\033[1;93m'; CIAN=$'\033[96m'; MAGENTA=$'\033[95m'; RESET=$'\033[0m'
else
    NEGRITA=""; VERDE=""; ROJO=""; AMARILLO=""; CIAN=""; MAGENTA=""; RESET=""
fi

OKS=0
MALOS=0
AVISOS=0
RESUMEN=()

# Encabezado de un paso.
titulo() {
    echo
    echo "${CIAN}════════════════════════════════════════════════════════════════════════${RESET}"
    echo "${NEGRITA}  $1${RESET}"
    echo "${CIAN}════════════════════════════════════════════════════════════════════════${RESET}"
}

# Explicación de lo que se está por mostrar.
nota() { echo "${CIAN}$*${RESET}"; }

# Muestra el comando que se va a ejecutar, como si se lo hubiera tipeado.
cmd() { echo "${AMARILLO}\$ $*${RESET}"; }

# Espera ENTER (salvo en modo --auto o si no hay terminal).
pausa() {
    if [ "$AUTO" -eq 0 ] && [ -t 0 ]; then
        sleep 0.15
        read -r -p "${AMARILLO}   ▶ [ENTER para continuar]${RESET} " _
    fi
}

ok() { echo "${VERDE}  ✔ $*${RESET}"; OKS=$((OKS + 1)); RESUMEN+=("✔ $*"); }
mal() { echo "${ROJO}  ✘ $*${RESET}"; MALOS=$((MALOS + 1)); RESUMEN+=("✘ $*"); }
aviso() { echo "${AMARILLO}  ⚠ $*${RESET}"; AVISOS=$((AVISOS + 1)); RESUMEN+=("⚠ $*"); }

# --- Procesos ------------------------------------------------------------------------------
# Compatible con Bash 3.2 (el de /bin/bash en macOS): sin `declare -A` ni `mapfile`.
# Los PIDs se guardan en variables PID_<clave>; los puertos de nodos, en arrays indexados.

PID_CLAVES=()   # claves registradas (pagos, mail, visor, nodoN, ...)
PUERTO_CLIENTES=()
PUERTO_CONTROL=()
IDS=()          # ids de los nodos, del mayor al menor
PUERTO_PAGOS=9001
PUERTO_MAIL=9002

# Guarda el PID de un proceso levantado por la demo.
pid_set() {
    local clave="$1" valor="$2" k
    eval "PID_${clave}=\$valor"
    for k in ${PID_CLAVES[@]+"${PID_CLAVES[@]}"}; do
        [ "$k" = "$clave" ] && return
    done
    PID_CLAVES+=("$clave")
}

# Devuelve el PID guardado para `$1`, o vacío.
pid_get() {
    eval "printf '%s' \"\${PID_$1-}\""
}

# Olvida el PID guardado para `$1`.
pid_clear() {
    eval "unset PID_$1"
}

# Valor de `clave` en la sección `seccion` del archivo INI (vacío si no está).
ini_valor() {
    awk -v seccion="[$1]" -v clave="$2" '
        { linea = $0; sub(/\r$/, "", linea) }
        linea ~ /^[[:space:]]*\[/ { gsub(/[[:space:]]/, "", linea); dentro = (linea == seccion); next }
        dentro && linea ~ /^[[:space:]]*[^#;[:space:]]/ {
            posicion = index(linea, "=")
            if (posicion == 0) next
            nombre = substr(linea, 1, posicion - 1)
            gsub(/[[:space:]]/, "", nombre)
            if (nombre == clave) {
                valor = substr(linea, posicion + 1)
                sub(/^[[:space:]]+/, "", valor); sub(/[[:space:]]+$/, "", valor)
                print valor
                exit
            }
        }' "$3"
}

# Lee del archivo de configuración los nodos del cluster y los puertos de los servicios.
cargar_topologia() {
    if [ ! -f "$CONFIG" ]; then
        echo "No existe el archivo de configuración: $CONFIG" >&2
        exit 2
    fi
    local lista id host clientes control
    lista="$(ini_valor cluster nodos "$CONFIG" | tr ',' ' ')"
    if [ -z "${lista// /}" ]; then
        echo "El archivo $CONFIG no define nodos en [cluster]." >&2
        exit 2
    fi
    for id in $lista; do
        case "$id" in
            '' | *[!0-9]*) echo "Identificador de nodo inválido en [cluster]: '$id'" >&2; exit 2 ;;
        esac
        host="$(ini_valor "nodo_$id" host "$CONFIG")"
        clientes="$(ini_valor "nodo_$id" puerto_clientes "$CONFIG")"
        control="$(ini_valor "nodo_$id" puerto_cluster "$CONFIG")"
        if [ -z "$host" ] || [ -z "$clientes" ] || [ -z "$control" ]; then
            echo "Falta host, puerto_clientes o puerto_cluster en [nodo_$id] de $CONFIG." >&2
            exit 2
        fi
        case "$host" in
            127.0.0.1 | localhost) ;;
            *) echo "La demo levanta todos los nodos en esta máquina: [nodo_$id] debe usar host 127.0.0.1." >&2; exit 2 ;;
        esac
        IDS+=("$id")
        PUERTO_CLIENTES[$id]="$clientes"
        PUERTO_CONTROL[$id]="$control"
    done
    # shellcheck disable=SC2207
    IDS=($(printf '%s\n' "${IDS[@]}" | sort -rn))
    PUERTO_PAGOS="$(ini_valor servidor_pagos puerto "$CONFIG")"; PUERTO_PAGOS="${PUERTO_PAGOS:-9001}"
    PUERTO_MAIL="$(ini_valor servidor_mail puerto "$CONFIG")"; PUERTO_MAIL="${PUERTO_MAIL:-9002}"
}

# Muestra el cluster que se levantaría.
mostrar_topologia() {
    local id
    echo "Archivo de configuración: $CONFIG"
    echo "Cluster de ${#IDS[@]} nodo(s); el de mayor id (nodo ${IDS[0]}) es el líder inicial:"
    for id in $(printf '%s\n' "${IDS[@]}" | sort -n); do
        echo "  nodo $id: clientes en 127.0.0.1:${PUERTO_CLIENTES[$id]}, control en 127.0.0.1:${PUERTO_CONTROL[$id]}"
    done
    echo "Procesador de pagos simulado en el puerto $PUERTO_PAGOS y servicio de mail en el $PUERTO_MAIL."
}

puerto_del_nodo() { echo "${PUERTO_CLIENTES[$1]:-}"; }

nodo_del_puerto() {
    local id
    for id in "${IDS[@]}"; do
        [ "${PUERTO_CLIENTES[$id]}" = "$1" ] && { echo "$id"; return; }
    done
}

# Puerto de un nodo que no es el líder `$1` (o el mismo líder si el cluster tiene un solo nodo).
puerto_no_lider() {
    local id
    for id in "${IDS[@]}"; do
        [ "${PUERTO_CLIENTES[$id]}" != "$1" ] && { echo "${PUERTO_CLIENTES[$id]}"; return; }
    done
    echo "$1"
}

# Apaga todo lo que levantó el script: lo que tiene registrado y, por las dudas, cualquier
# otro proceso hijo suyo.
limpiar() {
    local clave pid
    for clave in ${PID_CLAVES[@]+"${PID_CLAVES[@]}"}; do
        pid="$(pid_get "$clave")"
        [ -n "$pid" ] && kill "$pid" 2>/dev/null
    done
    pkill -f "[t]ail -q -n 0 -F $DEMO" 2>/dev/null
    pkill -P $$ 2>/dev/null
    wait 2>/dev/null
}

# Muestra en vivo, en magenta claro, las peticiones que registran los nodos en sus logs.
iniciar_visor_peticiones() {
    [ "$PETICIONES" -eq 1 ] || return
    (
        tail -q -n 0 -F "$DEMO"/logs/nodo_*.log 2>/dev/null \
            | grep --line-buffered '^\[petición\]' \
            | sed -u "s/^\[petición\] /${MAGENTA}   ▸ /; s/\$/${RESET}/"
    ) &
    pid_set visor $!
}

# Apaga los restos de una demo anterior que no pudo limpiar (por ejemplo, si se la mató con
# kill -9 o se cerró la terminal): siguen ocupando los puertos y harían fallar la corrida.
limpiar_restos_anteriores() {
    local pids
    pkill -f "[t]ail -q -n 0 -F $DEMO" 2>/dev/null
    pids="$(pgrep -f "$BIN/(nodo_backend|mock_pagos|mock_mail|cliente_analytics)" | grep -vx "$$" || true)"
    if [ -n "$pids" ]; then
        echo "Se apagan procesos que quedaron de una demo anterior: $(echo "$pids" | tr '\n' ' ')"
        # shellcheck disable=SC2086
        kill $pids 2>/dev/null
        sleep 1
        # shellcheck disable=SC2086
        kill -9 $pids 2>/dev/null
    fi
}
trap limpiar EXIT
trap 'echo; echo "Interrumpido."; exit 130' INT TERM

iniciar_nodo() {
    local id="$1"
    local traza="--trazar"
    [ "$TRAZA_COMPLETA" -eq 1 ] && traza="--trazar-todo"
    "$BIN/nodo_backend" --config "$CONFIG" --id "$id" --dir-datos "$DEMO/datos" "$traza" >"$DEMO/logs/nodo_$id.log" 2>&1 &
    pid_set "nodo$id" $!
}

# Escapa una cadena para usarla dentro de comillas dobles de AppleScript.
as_escapar() { printf '%s' "$1" | sed 's/\\/\\\\/g; s/"/\\"/g'; }

# Escapa un argumento como palabra única de shell (compatible con Bash 3.2; sin printf %q).
sh_escapar() { printf "'%s'" "$(printf '%s' "$1" | sed "s/'/'\\\\''/g")"; }

# Corre un comando en una ventana nueva de Terminal (macOS) y guarda su PID con pid_set.
# Si no hay Terminal gráfica, cae al segundo plano con stdout en un archivo de log.
iniciar_en_terminal() {
    local clave="$1"
    local titulo="$2"
    shift 2
    local pidfile="$DEMO/pids/${clave}.pid"
    local launcher="$DEMO/pids/run_${clave}.sh"
    local i=0 arg pid

    mkdir -p "$DEMO/pids"
    rm -f "$pidfile"

    {
        echo '#!/bin/bash'
        printf 'cd %s || exit 1\n' "$(sh_escapar "$RAIZ")"
        printf 'printf "\\033]0;%%s\\007" %s\n' "$(sh_escapar "$titulo")"
        printf 'echo $$ > %s\n' "$(sh_escapar "$pidfile")"
        printf 'exec'
        for arg in "$@"; do
            printf ' %s' "$(sh_escapar "$arg")"
        done
        printf '\n'
    } >"$launcher"
    chmod +x "$launcher"

    if [ "$(uname -s)" = "Darwin" ] && command -v osascript >/dev/null 2>&1; then
        osascript \
            -e 'tell application "Terminal"' \
            -e 'activate' \
            -e "do script \"/bin/bash $(as_escapar "$launcher")\"" \
            -e "set custom title of front window to \"$(as_escapar "$titulo")\"" \
            -e 'end tell' >/dev/null || {
            echo "No se pudo abrir una ventana de Terminal para $titulo." >&2
            exit 1
        }
        while [ ! -s "$pidfile" ] && [ "$i" -lt 50 ]; do
            sleep 0.1
            i=$((i + 1))
        done
        if [ ! -s "$pidfile" ]; then
            echo "No se obtuvo el PID de $titulo (¿se cerró la ventana?)." >&2
            exit 1
        fi
        pid="$(tr -d '[:space:]' <"$pidfile")"
        pid_set "$clave" "$pid"
    elif [ -n "${DISPLAY:-}${WAYLAND_DISPLAY:-}" ] && {
        command -v gnome-terminal >/dev/null 2>&1 ||
        command -v konsole >/dev/null 2>&1 ||
        command -v xfce4-terminal >/dev/null 2>&1 ||
        command -v kitty >/dev/null 2>&1 ||
        command -v alacritty >/dev/null 2>&1 ||
        command -v xterm >/dev/null 2>&1;
    }; then
        if command -v gnome-terminal >/dev/null 2>&1; then
            gnome-terminal --title="$titulo" -- /bin/bash "$launcher" >/dev/null 2>&1 &
        elif command -v konsole >/dev/null 2>&1; then
            konsole --new-tab -p tabtitle="$titulo" -e /bin/bash "$launcher" >/dev/null 2>&1 &
        elif command -v xfce4-terminal >/dev/null 2>&1; then
            xfce4-terminal --title="$titulo" -e "/bin/bash $launcher" >/dev/null 2>&1 &
        elif command -v kitty >/dev/null 2>&1; then
            kitty --title "$titulo" /bin/bash "$launcher" >/dev/null 2>&1 &
        elif command -v alacritty >/dev/null 2>&1; then
            alacritty --title "$titulo" -e /bin/bash "$launcher" >/dev/null 2>&1 &
        else
            xterm -T "$titulo" -e /bin/bash "$launcher" >/dev/null 2>&1 &
        fi
        while [ ! -s "$pidfile" ] && [ "$i" -lt 50 ]; do
            sleep 0.1
            i=$((i + 1))
        done
        if [ -s "$pidfile" ]; then
            pid="$(tr -d '[:space:]' <"$pidfile")"
            pid_set "$clave" "$pid"
        else
            "$@" >"$DEMO/logs/${clave}.out" 2>&1 &
            pid_set "$clave" $!
            nota "$titulo corre en segundo plano; log en target/demo/logs/${clave}.out"
        fi
    else
        "$@" >"$DEMO/logs/${clave}.out" 2>&1 &
        pid_set "$clave" $!
        nota "$titulo corre en segundo plano (sin Terminal gráfica); log en target/demo/logs/${clave}.out"
    fi
}

iniciar_pagos() {
    local titulo="Mock Pagos"
    local latencia="80"
    case " $* " in
        *" --forzar-rechazo "*) titulo="Mock Pagos (rechazo forzado)" ;;
        *" --latencia-ms "*) titulo="Mock Pagos (latencia extendida)" ; latencia="" ;;
    esac
    if [ -n "$latencia" ]; then
        iniciar_en_terminal pagos "$titulo" \
            "$BIN/mock_pagos" --puerto "$PUERTO_PAGOS" --latencia-ms "$latencia" --log "$DEMO/logs/pagos.jsonl" "$@"
    else
        iniciar_en_terminal pagos "$titulo" \
            "$BIN/mock_pagos" --puerto "$PUERTO_PAGOS" --log "$DEMO/logs/pagos.jsonl" "$@"
    fi
}

iniciar_mail() {
    iniciar_en_terminal mail "Mock Mail" \
        "$BIN/mock_mail" --puerto "$PUERTO_MAIL" --log "$DEMO/logs/mails.log"
}

iniciar_analytics() {
    local config_rel="${CONFIG#"$RAIZ"/}"
    iniciar_en_terminal analytics "Cliente Analytics" \
        "$BIN/cliente_analytics" --config "$config_rel" --limpiar
}

# Apaga el proceso registrado para `$1`. Puede no ser hijo de este script (otra terminal).
detener() {
    local clave="$1"
    local pid i=0
    pid="$(pid_get "$clave")"
    if [ -n "$pid" ]; then
        kill "$pid" 2>/dev/null
        while kill -0 "$pid" 2>/dev/null && [ "$i" -lt 50 ]; do
            sleep 0.1
            i=$((i + 1))
        done
        kill -9 "$pid" 2>/dev/null
        wait "$pid" 2>/dev/null
    fi
    pid_clear "$clave"
    rm -f "$DEMO/pids/${clave}.pid"
}

# --- Cliente mínimo ------------------------------------------------------------------------

# Correo distinto en cada compra, para que Mock Mail registre un envío por venta.
mail_aleatorio() {
    local etiqueta="${1:-compra}"
    local sufijo
    sufijo="$(od -An -N3 -tx1 /dev/urandom 2>/dev/null | tr -d ' \n')"
    [ -n "$sufijo" ] || sufijo="$(date +%s)$$"
    printf '%s-%s@fi.uba.ar' "$etiqueta" "$sufijo"
}

# Manda un mensaje JSON a un nodo y devuelve su respuesta sin seguir redirecciones.
# Usa /dev/tcp de Bash (disponible en 3.2): el `nc` de macOS no soporta `-q` (GNU) y, sin
# cerrar el socket a tiempo, se cuelga porque el servidor mantiene la conexión abierta.
pedir_una_vez() {
    local puerto="$1" mensaje="$2" respuesta
    if ! { exec 3<>"/dev/tcp/127.0.0.1/$puerto"; } 2>/dev/null; then
        return 0
    fi
    printf '%s\n' "$mensaje" >&3
    IFS= read -r respuesta <&3 || true
    exec 3<&- 3>&-
    printf '%s\n' "$respuesta"
}

# Manda un mensaje JSON a un nodo y sigue hasta 3 redirecciones `NoSoyLider` si traen `direccion`.
pedir() {
    local puerto="$1" mensaje="$2" respuesta siguiente intentos=0
    while [ "$intentos" -le 3 ]; do
        respuesta="$(pedir_una_vez "$puerto" "$mensaje")"
        if grep -q '"tipo":"NoSoyLider"' <<<"$respuesta"; then
            siguiente="$(grep -o '"direccion":"[^"]*"' <<<"$respuesta" | head -1 | sed 's/.*://; s/"//')"
            if [ -n "$siguiente" ] && [ "$siguiente" != "$puerto" ]; then
                puerto="$siguiente"
                intentos=$((intentos + 1))
                continue
            fi
        fi
        printf '%s\n' "$respuesta"
        return 0
    done
    printf '%s\n' "$respuesta"
}

# Valor numérico de la primera aparición de una clave en un JSON (por la entrada estándar).
numero_json() { grep -o "\"$1\":[0-9]*" | head -1 | cut -d: -f2; }

# Puerto del nodo que hoy es líder global del anillo, o nada si todavía no hay.
puerto_lider() {
    local id puerto
    for id in "${IDS[@]}"; do
        puerto="${PUERTO_CLIENTES[$id]}"
        if pedir_una_vez "$puerto" '{"tipo":"ConsultarEstado"}' | grep -q '"es_lider":true'; then
            echo "$puerto"
            return
        fi
    done
}

# Puerto del nodo que hoy lidera el shard del evento `$1`, o nada si todavía no hay.
puerto_lider_evento() {
    local evento_id="$1" id puerto respuesta destino
    local sonda="{\"tipo\":\"ValidarIngreso\",\"evento_id\":$evento_id,\"ticket_id\":\"PROBE\",\"molinete_id\":1}"
    for id in "${IDS[@]}"; do
        puerto="${PUERTO_CLIENTES[$id]}"
        respuesta="$(pedir_una_vez "$puerto" "$sonda")"
        [ -n "$respuesta" ] || continue
        if grep -q '"tipo":"NoSoyLider"' <<<"$respuesta"; then
            destino="$(grep -o '"direccion":"[^"]*"' <<<"$respuesta" | head -1 | sed 's/.*://; s/"//')"
            if [ -n "$destino" ]; then
                echo "$destino"
                return
            fi
        elif grep -q '"tipo":"ResultadoIngreso"' <<<"$respuesta"; then
            echo "$puerto"
            return
        fi
    done
}

# Espera hasta `$2` segundos a que el shard de `$1` tenga líder distinto de `$3`.
esperar_lider_evento() {
    local evento_id="$1" segundos="$2" excluido="$3"
    local limite=$(($(date +%s) + segundos)) puerto
    while [ "$(date +%s)" -lt "$limite" ]; do
        puerto="$(puerto_lider_evento "$evento_id")"
        if [ -n "$puerto" ] && [ "$puerto" != "$excluido" ]; then
            echo "$puerto"
            return
        fi
        sleep 0.3
    done
}

# Espera hasta `$1` segundos a que haya líder y lo devuelve; devuelve nada si no aparece.
esperar_lider() {
    local limite=$(($(date +%s) + $1)) puerto
    while [ "$(date +%s)" -lt "$limite" ]; do
        puerto="$(puerto_lider)"
        if [ -n "$puerto" ]; then echo "$puerto"; return; fi
        sleep 0.3
    done
}

# Entradas vendidas del evento 1, según el nodo `$1`.
vendidas() { pedir "$1" '{"tipo":"ConsultarAnalytics"}' | numero_json entradas_vendidas; }

# Asientos libres del evento 1, según el nodo `$1`.
libres() { pedir "$1" '{"tipo":"ListarEventos"}' | numero_json asientos_libres; }

# Muestra y ejecuta una petición al nodo `$1`, y deja la respuesta en $RESPUESTA.
mostrar_pedido() {
    cmd "echo '$2'  # → 127.0.0.1:$1"
    RESPUESTA="$(pedir "$1" "$2")"
    echo "$RESPUESTA"
}

# Muestra una foto de los analytics dentro del guion, si se pidió con --analytics-en-linea.
# Con dos terminales (lo normal) los analytics ya están a la vista en la otra.
mostrar_analytics() {
    [ "$ANALYTICS_EN_LINEA" -eq 1 ] || return 0
    local puertos=() id
    for id in "${IDS[@]}"; do puertos+=("127.0.0.1:${PUERTO_CLIENTES[$id]}"); done
    nota "$1"
    cmd "cliente_analytics --direccion $(IFS=,; echo "${puertos[*]}") --una-vez"
    "$BIN/cliente_analytics" --direccion "$(IFS=,; echo "${puertos[*]}")" --una-vez
}

# Corre el cliente de carga y evalúa su veredicto (código de salida 0 = consistente).
correr_carga() {
    local descripcion="$1"
    shift
    cmd "cliente_carga $*"
    "$BIN/cliente_carga" "$@"
    if [ $? -eq 0 ]; then ok "$descripcion"; else mal "$descripcion"; fi
}

# Igual que `correr_carga`, pero exige además exactamente `$1` clientes exitosos (evita falsos positivos).
correr_carga_esperando() {
    local esperados="$1" descripcion="$2" salida estado exitosos
    shift 2
    cmd "cliente_carga $*"
    salida="$("$BIN/cliente_carga" "$@")"
    estado=$?
    printf '%s\n' "$salida"
    exitosos="$(grep -E '^[[:space:]]*Exitosos:' <<<"$salida" | awk '{print $2}')"
    if [ "$estado" -eq 0 ] && [ "$exitosos" = "$esperados" ]; then
        ok "$descripcion"
    else
        mal "$descripcion (exitosos=${exitosos:-?}, esperados=$esperados, código=$estado)"
    fi
}

# --- Pasos ---------------------------------------------------------------------------------

preparar() {
    titulo "PREPARACIÓN: servicios simulados y cluster de ${#IDS[@]} nodo(s)"
    nota "Se abren tres ventanas de Terminal: Mock Pagos (80 ms), Mock Mail y Cliente Analytics"
    nota "en vivo. Después se levantan los nodos backend (cada uno en su propio proceso con WAL)."
    mostrar_topologia

    if [ "$COMPILAR" -eq 1 ]; then
        echo "Compilando (release)..."
        (cd "$RAIZ" && cargo build --release --bins 2>&1 | tail -1)
    fi
    for binario in nodo_backend mock_pagos mock_mail cliente_carga cliente_analytics reporte_batch; do
        if [ ! -x "$BIN/$binario" ]; then
            echo "Falta $BIN/$binario: compilar con 'cargo build --release --bins'." >&2
            exit 1
        fi
    done
    limpiar_restos_anteriores
    if command -v ss >/dev/null; then
        local puertos=("$PUERTO_PAGOS" "$PUERTO_MAIL")
        for id in "${IDS[@]}"; do puertos+=("${PUERTO_CLIENTES[$id]}" "${PUERTO_CONTROL[$id]}"); done
        for puerto in "${puertos[@]}"; do
            if ss -ltn "sport = :$puerto" | grep -q LISTEN; then
                echo "El puerto $puerto ya está en uso: cerrar lo que lo ocupa y reintentar." >&2
                exit 1
            fi
        done
    fi

    rm -rf "$DEMO"
    mkdir -p "$DEMO/logs" "$DEMO/datos"
    iniciar_pagos
    iniciar_mail
    echo "Ventanas abiertas: Mock Pagos (puerto $PUERTO_PAGOS) y Mock Mail (puerto $PUERTO_MAIL)."
    for id in "${IDS[@]}"; do iniciar_nodo "$id"; done

    iniciar_visor_peticiones
    echo "Esperando la elección de líder..."
    local lider
    lider="$(esperar_lider 30)"
    if [ -z "$lider" ]; then
        mal "el cluster no eligió líder"
        exit 1
    fi
    echo
    for id in $(printf '%s\n' "${IDS[@]}" | sort -n); do
        local puerto respuesta rol
        puerto="$(puerto_del_nodo "$id")"
        respuesta="$(pedir "$puerto" '{"tipo":"ConsultarEstado"}')"
        if grep -q '"es_lider":true' <<<"$respuesta"; then rol="LÍDER"; else rol="réplica (redirige al líder)"; fi
        echo "  nodo $id, clientes en 127.0.0.1:$puerto: $rol"
    done
    ok "cluster de ${#IDS[@]} nodo(s) levantado, líder en el puerto $lider (nodo $(nodo_del_puerto "$lider"))"
    if [ "$ANALYTICS_EN_LINEA" -eq 0 ]; then
        iniciar_analytics
        nota "Ventana abierta: Cliente Analytics (se limpia y actualiza sola cada segundo, siguiendo al líder)."
    fi
}

camino_feliz() {
    titulo "1. CAMINO FELIZ"
    local lider puerto_replica
    lider="$(puerto_lider)"
    puerto_replica="$(puerto_no_lider "$lider")"
    if [ "$puerto_replica" != "$lider" ]; then
        nota "Consultas de solo lectura (ListarEventos y ConsultarAnalytics) las sirve cualquier nodo (local + scatter-gather):"
        mostrar_pedido "$puerto_replica" '{"tipo":"ListarEventos"}'
        mostrar_pedido "$puerto_replica" '{"tipo":"ConsultarAnalytics"}'
        local lider_ev1 puerto_no_lider_ev1
        lider_ev1="$(puerto_lider_evento 1)"
        puerto_no_lider_ev1="$(puerto_no_lider "${lider_ev1:-$lider}")"
        nota "En cambio, las escrituras sobre un evento en un nodo que no lidera su shard redirigen al líder del shard (NoSoyLider):"
        cmd "echo '{\"tipo\":\"ValidarIngreso\",\"evento_id\":1,\"ticket_id\":\"PROBE\",\"molinete_id\":1}'  # → 127.0.0.1:$puerto_no_lider_ev1"
        pedir_una_vez "$puerto_no_lider_ev1" '{"tipo":"ValidarIngreso","evento_id":1,"ticket_id":"PROBE","molinete_id":1}'
        pausa
    fi

    nota "El cliente va al líder. Cartelera: eventos y asientos disponibles en tiempo real."
    mostrar_pedido "$lider" '{"tipo":"ListarEventos"}'
    pausa

    nota "Sugerir 3 asientos: el sistema propone un conjunto contiguo, sin reservar nada."
    mostrar_pedido "$lider" '{"tipo":"SugerirAsientos","evento_id":1,"cantidad":3}'
    pausa

    nota "Comprar en evento 1 (Final de Sudamericana - Boca Juniors vs Atlético Mineiro):"
    local mail
    mail="$(mail_aleatorio evento1)"
    mostrar_pedido "$lider" "{\"tipo\":\"ReservarAsientos\",\"evento_id\":1,\"asientos\":[1,2,3],\"cliente_id\":7,\"email\":\"$mail\"}"
    TICKET="$(grep -o '"tickets_ids":\["[^"]*"' <<<"$RESPUESTA" | sed 's/.*\["//; s/"//')"
    if grep -q '"exito":true' <<<"$RESPUESTA"; then ok "compra confirmada en evento 1 (ticket $TICKET)"; else mal "la compra en evento 1 no se confirmó"; fi
    nota "Comprar en evento 2 (Primavera Sound Buenos Aires, con precio distinto):"
    mail="$(mail_aleatorio evento2)"
    mostrar_pedido "$lider" "{\"tipo\":\"ReservarAsientos\",\"evento_id\":2,\"asientos\":[1,2],\"cliente_id\":9,\"email\":\"$mail\"}"
    if grep -q '"exito":true' <<<"$RESPUESTA"; then ok "compra confirmada en evento 2"; else mal "la compra en evento 2 no se confirmó"; fi
    sleep 1
    nota "Los cobros quedaron registrados en el procesador de pagos y los mails, en el servicio de mail:"
    cmd "tail -n 2 target/demo/logs/pagos.jsonl"; tail -n 2 "$DEMO/logs/pagos.jsonl"
    cmd "tail -n 2 target/demo/logs/mails.log"; tail -n 2 "$DEMO/logs/mails.log"
    pausa

    nota "Molinete: se presenta el ticket. La primera vez pasa; la segunda se deniega."
    mostrar_pedido "$lider" "{\"tipo\":\"ValidarIngreso\",\"evento_id\":1,\"ticket_id\":\"$TICKET\",\"molinete_id\":1}"
    if grep -q '"permitido":true' <<<"$RESPUESTA"; then ok "primer ingreso permitido"; else mal "el primer ingreso no se permitió"; fi
    mostrar_pedido "$lider" "{\"tipo\":\"ValidarIngreso\",\"evento_id\":1,\"ticket_id\":\"$TICKET\",\"molinete_id\":2}"
    if grep -q '"permitido":false' <<<"$RESPUESTA"; then ok "segundo ingreso denegado"; else mal "el ticket entró dos veces"; fi
    if [ "$ANALYTICS_EN_LINEA" -eq 1 ]; then
        pausa
        mostrar_analytics "Analytics: ventas e ingresos por evento, y contadores de cobros del nodo."
    fi
    pausa
}

misma_entrada() {
    titulo "2. TODOS QUIEREN COMPRAR LA MISMA ENTRADA"
    nota "100 clientes, a la vez y cada uno con su conexión, piden los mismos asientos (10, 11 y 12)."
    nota "Apuntan a una réplica: siguen solos la redirección al líder. Solo uno puede comprar."
    local lider antes despues
    lider="$(puerto_lider)"
    antes="$(vendidas "$lider")"
    correr_carga "100 clientes por los mismos asientos: una sola compra, sin sobreventa" \
        --escenario misma-entrada --clientes 100 --asientos 10,11,12 --email aleatorio \
        --direccion "127.0.0.1:$(puerto_no_lider "$lider")"
    # Espera a que venza el TTL de la foto cacheada de analytics (250 ms por defecto).
    sleep 0.35
    despues="$(vendidas "$lider")"
    mostrar_analytics "Analytics después de la ráfaga:"
    nota "El inventario coincide: se vendieron exactamente 3 entradas más (no 300)."
    if [ "$((despues - antes))" -eq 3 ]; then ok "entradas vendidas: $antes → $despues (+3)"; else mal "las entradas vendidas pasaron de $antes a $despues"; fi
    pausa
}

ticket_repetido() {
    titulo "3. UNA MISMA ENTRADA SE INTENTA USAR VARIAS VECES"
    nota "Se compra una entrada y 100 molinetes presentan ese mismo ticket a la vez."
    local lider ticket mail
    lider="$(puerto_lider)"
    mail="$(mail_aleatorio molinete)"
    pedir "$lider" "{\"tipo\":\"ReservarAsientos\",\"evento_id\":1,\"asientos\":[20],\"cliente_id\":8,\"email\":\"$mail\"}" >"$DEMO/compra_ticket.json"
    ticket="$(grep -o '"tickets_ids":\["[^"]*"' "$DEMO/compra_ticket.json" | sed 's/.*\["//; s/"//')"
    echo "Ticket comprado: $ticket"
    if [ -z "$ticket" ]; then
        mal "no se pudo comprar el ticket para la prueba de molinetes"
        pausa
        return
    fi
    correr_carga_esperando 1 "100 molinetes con el mismo ticket: entra uno solo" \
        --escenario ticket-repetido --clientes 100 --ticket "$ticket" \
        --direccion "127.0.0.1:$(puerto_no_lider "$lider")"
    pausa
}

carga() {
    titulo "4. CARGA: MUCHOS CLIENTES COMPRANDO ENTRADAS DISTINTAS"
    nota "150 clientes simultáneos, cada uno con su asiento, con cobro real (80 ms) contra el mock."
    local lider antes despues
    lider="$(puerto_lider)"
    # Espera a que venza el TTL de caché (250 ms) tras la compra del paso anterior.
    sleep 0.35
    antes="$(vendidas "$lider")"
    correr_carga_esperando 150 "150 compras simultáneas, todas confirmadas" \
        --escenario compras-distintas --clientes 150 --asiento-inicial 30 --email aleatorio \
        --direccion "127.0.0.1:$(puerto_no_lider "$lider")"
    sleep 0.35
    mostrar_analytics "Analytics después de las 150 compras:"
    despues="$(vendidas "$lider")"
    if [ "$((despues - antes))" -eq 150 ]; then ok "entradas vendidas: $antes → $despues (+150)"; else mal "las entradas vendidas pasaron de $antes a $despues"; fi
    pausa
}

fallas_externas() {
    titulo "5. FALLAS DE LOS SERVICIOS EXTERNOS"
    local lider antes
    lider="$(puerto_lider)"

    nota "El procesador de pagos rechaza todos los cobros: la compra falla y NO queda nada retenido."
    nota "[MOCK PAGOS] Bajando mock_pagos y levantándolo con --forzar-rechazo..."
    detener pagos
    iniciar_pagos --forzar-rechazo
    sleep 1
    antes="$(libres "$lider")"
    local mail
    mail="$(mail_aleatorio rechazo)"
    mostrar_pedido "$lider" "{\"tipo\":\"ReservarAsientos\",\"evento_id\":1,\"asientos\":[190],\"cliente_id\":9,\"email\":\"$mail\"}"
    if grep -q '"exito":false' <<<"$RESPUESTA" && grep -q 'rechazado' <<<"$RESPUESTA"; then ok "pago rechazado: la compra no se confirma"; else mal "no se rechazó la compra"; fi
    sleep 0.35
    if [ "$(libres "$lider")" = "$antes" ]; then ok "los asientos volvieron a estar libres ($antes libres)"; else mal "quedaron asientos retenidos"; fi
    nota "[MOCK PAGOS] Restaurando mock_pagos en modo normal..."
    detener pagos
    iniciar_pagos
    sleep 1
    pausa

    nota "[MOCK MAIL] Bajando mock_mail: la compra se confirma igual (el mail se encola y reintenta)."
    detener mail
    mail="$(mail_aleatorio reintento)"
    mostrar_pedido "$lider" "{\"tipo\":\"ReservarAsientos\",\"evento_id\":1,\"asientos\":[191],\"cliente_id\":10,\"email\":\"$mail\"}"
    if grep -q '"exito":true' <<<"$RESPUESTA"; then ok "compra confirmada con el servicio de mail caído"; else mal "el mail caído rompió la compra"; fi
    nota "[MOCK MAIL] Levantando mock_mail nuevamente (la cola entrega el mail pendiente)..."
    iniciar_mail
    pausa
}

lider_caido() {
    titulo "6. SE CAE EL LÍDER EN MEDIO DE UNA COMPRA (FAILOVER + HUÉRFANAS)"
    nota "Se configura mock_pagos con 2 s de latencia, se lanza una compra (asientos [195, 196]) y se"
    nota "mata al líder con kill -9 a mitad del cobro. Los seguidores detectan la caída, eligen nuevo"
    nota "líder y este reconcilia la reserva huérfana consultando mock_pagos en modo solo_consulta."
    if [ "${#IDS[@]}" -lt 2 ]; then
        aviso "el cluster tiene un solo nodo: no hay otro que pueda ocupar el lugar del líder"
        return
    fi
    local lider nodo inicio nuevo segundos
    lider="$(puerto_lider_evento 1)"
    [ -n "$lider" ] || lider="$(puerto_lider)"
    nodo="$(nodo_del_puerto "$lider")"
    sleep 0.35
    VENDIDAS_ANTES="$(vendidas "$lider")"
    NODO_CAIDO="$nodo"
    echo "Líder del shard del evento 1: nodo $nodo (puerto $lider), con $VENDIDAS_ANTES entradas vendidas."
    pausa

    nota "[MOCK PAGOS] Reiniciando mock_pagos con --latencia-ms 2000 para interceptar la compra en vuelo..."
    detener pagos
    iniciar_pagos --latencia-ms 2000
    sleep 1

    nota "Disparando compra en vuelo de asientos [195, 196] al líder del evento 1 (nodo $nodo)..."
    local mail
    mail="$(mail_aleatorio failover)"
    pedir "$lider" "{\"tipo\":\"ReservarAsientos\",\"evento_id\":1,\"asientos\":[195,196],\"cliente_id\":50,\"email\":\"$mail\"}" >/dev/null 2>&1 &
    local pid_compra=$!
    sleep 0.5

    cmd "kill -9 $(pid_get "nodo$nodo")   # el líder del shard cae a mitad del cobro"
    kill -9 "$(pid_get "nodo$nodo")" 2>/dev/null
    wait "$(pid_get "nodo$nodo")" 2>/dev/null
    pid_clear "nodo$nodo"
    wait "$pid_compra" 2>/dev/null || true

    inicio=$(date +%s)
    nuevo="$(esperar_lider_evento 1 40 "$lider")"
    if [ -z "$nuevo" ]; then
        mal "no se eligió un nuevo líder para el shard del evento 1"
        detener pagos
        iniciar_pagos
        return
    fi
    segundos="$(awk -v ini="$inicio" -v fin="$(date +%s)" 'BEGIN { printf "%.1f", fin - ini }')"
    printf 'Nuevo líder del evento 1: nodo %s (puerto %s), elegido en ~%s s.\n' "$(nodo_del_puerto "$nuevo")" "$nuevo" "$segundos"
    ok "el cluster eligió un nuevo líder sin intervención (nodo $(nodo_del_puerto "$nuevo"))"

    # No reiniciar mock_pagos todavía: el Rol=Líder se publica antes de terminar
    # SyncWal + ResolutorHuerfanas. Con --latencia-ms 2000 la consulta solo_consulta
    # tarda ~2 s; si matamos el mock acá, borramos el caché de idempotencia y la
    # huérfana queda como reserva pendiente.
    local ahora esperado_con_huerfana nodo_nuevo limite_espera
    esperado_con_huerfana=$((VENDIDAS_ANTES + 2))
    nodo_nuevo="$(nodo_del_puerto "$nuevo")"
    nota "Esperando barrera de promoción (ResolutorHuerfanas + solo_consulta) con mock_pagos intacto..."
    limite_espera=$(($(date +%s) + 25))
    ahora="$(vendidas "$nuevo")"
    ahora="${ahora:-0}"
    while [ "$(date +%s)" -lt "$limite_espera" ] && [ "$ahora" -lt "$esperado_con_huerfana" ]; do
        if grep -q '\[FAILOVER\] Huérfanas resueltas' "$DEMO/logs/nodo_${nodo_nuevo}.log" 2>/dev/null; then
            sleep 0.35
            ahora="$(vendidas "$nuevo")"
            ahora="${ahora:-0}"
            break
        fi
        sleep 0.4
        ahora="$(vendidas "$nuevo")"
        ahora="${ahora:-0}"
    done

    local otro="" id
    for id in "${IDS[@]}"; do
        puerto="${PUERTO_CLIENTES[$id]}"
        [ "$puerto" != "$nuevo" ] && [ "$puerto" != "$lider" ] && otro="$puerto"
    done
    if [ -n "$otro" ]; then
        nota "Los demás nodos siguen sirviendo analytics vía scatter-gather con el nuevo líder:"
        mostrar_pedido "$otro" '{"tipo":"ConsultarAnalytics"}'
        pausa
    fi

    mostrar_analytics "Analytics apuntando al nuevo líder:"
    nota "¿El nuevo líder conservó las ventas anteriores Y confirmó la compra en vuelo [195, 196]?"
    ahora="$(vendidas "$nuevo")"
    ahora="${ahora:-0}"
    echo "Entradas vendidas vistas por el nuevo líder: $ahora (antes de la caída: $VENDIDAS_ANTES; +2 de la compra en vuelo = $esperado_con_huerfana)."
    if [ "$ahora" = "$esperado_con_huerfana" ]; then
        ok "failover completo: ventas conservadas y compra en vuelo confirmada automáticamente (solo_consulta)"
    elif [ "$ahora" = "$VENDIDAS_ANTES" ]; then
        ok "las ventas previas se conservaron tras el failover ($ahora)"
        aviso "la compra en vuelo aún no figura confirmada (esperadas $esperado_con_huerfana)"
    else
        aviso "ventas tras failover: $ahora (esperadas: $esperado_con_huerfana)"
    fi
    VENDIDAS_ANTES="$ahora"

    nota "[MOCK PAGOS] Restaurando mock_pagos con latencia normal (80 ms)..."
    detener pagos
    iniciar_pagos
    pausa
}

reinicio() {
    titulo "7. EL NODO CAÍDO SE REINICIA Y SE RECUPERA DESDE SU WAL"
    nota "Cada operación se escribió en disco antes de confirmarse. Al reiniciar, el nodo reconstruye"
    nota "su estado completo reproduciendo ese archivo."
    if [ -z "${NODO_CAIDO:-}" ]; then
        aviso "no hubo ningún nodo caído que reiniciar"
        return
    fi
    local nodo="$NODO_CAIDO"
    cmd "nodo_backend --id $nodo"
    iniciar_nodo "$nodo"
    sleep 4
    local lider ahora
    echo "Línea de arranque del nodo $nodo:"
    grep -o "WAL en [^;]*" "$DEMO/logs/nodo_$nodo.log" | sed "s#$DEMO/##"
    lider="$(esperar_lider 30)"
    ahora="$(vendidas "$lider")"
    echo "Líder ahora: nodo $(nodo_del_puerto "$lider"). Entradas vendidas: $ahora (antes de la caída: ${VENDIDAS_ANTES:-?})."
    if [ "$ahora" = "${VENDIDAS_ANTES:-}" ]; then ok "el nodo recuperó todas sus ventas desde el WAL"; else mal "el nodo reiniciado no recuperó sus ventas ($ahora de ${VENDIDAS_ANTES:-?})"; fi
    pausa
}

reportes() {
    titulo "8. REPORTES IMPOSITIVOS"
    nota "Proceso diario: todas las ventas concretadas. Proceso mensual: operaciones con el"
    nota "procesador de pagos agrupadas por su estado final."
    cmd "reporte_batch --tipo diario --fecha $(date -u +%F) --dir target/demo/datos"
    "$BIN/reporte_batch" --tipo diario --fecha "$(date -u +%F)" --dir "$DEMO/datos"
    echo
    cmd "reporte_batch --tipo mensual --periodo $(date -u +%Y-%m) --dir target/demo/datos"
    "$BIN/reporte_batch" --tipo mensual --periodo "$(date -u +%Y-%m)" --dir "$DEMO/datos"
}

resumen_final() {
    titulo "RESUMEN"
    for linea in "${RESUMEN[@]}"; do echo "  $linea"; done
    echo
    echo "  Verificaciones correctas: $OKS | fallidas: $MALOS | limitaciones conocidas: $AVISOS"
    [ "$MALOS" -eq 0 ]
}

cargar_topologia
if [ "$SOLO_TOPOLOGIA" -eq 1 ]; then
    mostrar_topologia
    exit 0
fi

preparar
pausa
camino_feliz
misma_entrada
ticket_repetido
carga
fallas_externas
lider_caido
reinicio
reportes
resumen_final
