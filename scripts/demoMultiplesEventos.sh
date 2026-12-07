#!/usr/bin/env bash
# Demo de cartelera con varios eventos (compras concurrentes entre eventos).
#
# Levanta mock de pagos, mock de mail y cliente_analytics cada uno en su propia
# ventana de Terminal, arranca el cluster del archivo de configuración y corre
# el escenario pedido.
#
# Uso:  ./scripts/demoMultiplesEventos.sh [--escenario NOMBRE] [--config ARCHIVO]
#                                       [--clientes N] [--auto] [--sin-compilar]
#                                       [--sin-peticiones] [--listar] [--ayuda]
#                                       [--recuperacion-compra-huerfana]
#   (sin --escenario)  corre compras-eventos-distintos
#   --escenario NOMBRE  escenario a ejecutar (ver --listar)
#   --recuperacion-compra-huerfana
#                       atajo del escenario de failover + reconciliación de
#                       compra huérfana (equivalente a
#                       --escenario recuperacion-compra-huerfana)
#   --config ARCHIVO    topología y cartelera (por defecto configs/cluster_5_nodos.ini)
#   --clientes N        clientes por evento (default 40; en sobrecarga-aleatoria, si
#                       N ≤ capacidad se usa capacidad+40 para forzar exceso)
#   --auto              sin pausas entre pasos
#   --sin-compilar      no recompila (usa target/release)
#   --sin-peticiones    no muestra en vivo las peticiones de los nodos
#   --listar            lista los escenarios disponibles y termina
#
# Escenarios:
#   compras-eventos-distintos
#       Varias ráfagas de cliente_carga en paralelo, una por evento de la
#       cartelera. Cada ráfaga compra asientos distintos dentro de su evento.
#       No debe haber colisiones entre eventos (ni sobreventa dentro de cada uno).
#   sobrecarga-aleatoria
#       Más clientes que butacas en cada evento. Cada cliente elige un asiento al
#       azar dentro de la capacidad. Ráfagas en paralelo (tormenta apilada entre
#       eventos); sin sobreventa.
#   recuperacion-compra-huerfana
#       Ventas previas en el líder, mock_pagos lento (2 s), compra en vuelo y
#       kill -9 al líder a mitad del cobro. El nuevo líder reconcilia la reserva
#       huérfana (solo_consulta / idempotencia) sin cobrar doble.
#
# Compatible con Bash 3.2 (macOS). Los datos quedan en target/demo_multiples_eventos/
# (no toca data/ ni target/demo/). Al terminar (o con Ctrl+C) apaga lo que levantó.

set -u

# Eleva el límite de file descriptors en entornos con tope bajo (p. ej. macOS, 256 por defecto).
ulimit -n 4096 2>/dev/null || true

RAIZ="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
BIN="$RAIZ/target/release"
DEMO="$RAIZ/target/demo_multiples_eventos"
CONFIG="$RAIZ/configs/cluster_5_nodos.ini"
AUTO=0
COMPILAR=1
PETICIONES=1
CLIENTES_POR_EVENTO=40
ESCENARIO="compras-eventos-distintos"
SOLO_LISTAR=0
cd "$RAIZ" || exit 1

while [ $# -gt 0 ]; do
    case "$1" in
        --auto) AUTO=1 ;;
        --sin-compilar) COMPILAR=0 ;;
        --sin-peticiones) PETICIONES=0 ;;
        --listar) SOLO_LISTAR=1 ;;
        --escenario)
            if [ $# -lt 2 ]; then echo "Falta el nombre luego de --escenario" >&2; exit 2; fi
            ESCENARIO="$2"
            shift
            ;;
        --config)
            if [ $# -lt 2 ]; then echo "Falta el archivo luego de --config" >&2; exit 2; fi
            CONFIG="$(cd "$(dirname "$2")" 2>/dev/null && pwd)/$(basename "$2")"
            shift
            ;;
        --clientes)
            if [ $# -lt 2 ]; then echo "Falta el número luego de --clientes" >&2; exit 2; fi
            CLIENTES_POR_EVENTO="$2"
            shift
            ;;
        --recuperacion-compra-huerfana)
            ESCENARIO="recuperacion-compra-huerfana"
            ;;
        --ayuda | -h)
            awk 'NR > 1 && /^#/ { sub(/^# ?/, ""); print; next } NR > 1 { exit }' "${BASH_SOURCE[0]}"
            exit 0
            ;;
        compras-eventos-distintos | sobrecarga-aleatoria | recuperacion-compra-huerfana)
            ESCENARIO="$1"
            ;;
        *)
            echo "Opción o escenario desconocido: $1 (usar --ayuda o --listar)" >&2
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

titulo() {
    echo
    echo "${CIAN}════════════════════════════════════════════════════════════════════════${RESET}"
    echo "${NEGRITA}  $1${RESET}"
    echo "${CIAN}════════════════════════════════════════════════════════════════════════${RESET}"
}

nota() { echo "${CIAN}$*${RESET}"; }
cmd() { echo "${AMARILLO}\$ $*${RESET}"; }

pausa() {
    if [ "$AUTO" -eq 0 ] && [ -t 0 ]; then
        sleep 0.15
        read -r -p "${AMARILLO}   ▶ [ENTER para continuar]${RESET} " _
    fi
}

ok() { echo "${VERDE}  ✔ $*${RESET}"; OKS=$((OKS + 1)); RESUMEN+=("✔ $*"); }
mal() { echo "${ROJO}  ✘ $*${RESET}"; MALOS=$((MALOS + 1)); RESUMEN+=("✘ $*"); }
aviso() { echo "${AMARILLO}  ⚠ $*${RESET}"; AVISOS=$((AVISOS + 1)); RESUMEN+=("⚠ $*"); }

listar_escenarios() {
    echo "Escenarios disponibles:"
    echo "  compras-eventos-distintos"
    echo "      Múltiples clientes compran a la vez entradas de eventos distintos."
    echo "      Cada evento se atiende con su propio cliente_carga (compras-distintas)."
    echo "      No debe haber colisiones entre eventos ni sobreventa dentro de cada uno."
    echo "  sobrecarga-aleatoria"
    echo "      Más clientes que butacas en cada evento de la cartelera."
    echo "      Cada cliente compra un asiento al azar dentro de la capacidad del evento."
    echo "      Ráfagas en paralelo (cientos de clientes apilados); sin sobreventa."
    echo "  recuperacion-compra-huerfana  (también: --recuperacion-compra-huerfana)"
    echo "      Ventas previas en el líder; luego caída del líder a mitad de un cobro"
    echo "      lento. El nuevo líder reconcilia la compra huérfana sin cobro doble."
}

if [ "$SOLO_LISTAR" -eq 1 ]; then
    listar_escenarios
    exit 0
fi

# --- Procesos (Bash 3.2: sin declare -A ni mapfile) ----------------------------------------

PID_CLAVES=()
PUERTO_CLIENTES=()
PUERTO_CONTROL=()
IDS=()
EVENTOS=()
# Capacidades por id de evento: CAPACIDAD_<id>=filas*asientos_por_fila
PUERTO_PAGOS=9001
PUERTO_MAIL=9002

pid_set() {
    local clave="$1" valor="$2" k
    eval "PID_${clave}=\$valor"
    for k in ${PID_CLAVES[@]+"${PID_CLAVES[@]}"}; do
        [ "$k" = "$clave" ] && return
    done
    PID_CLAVES+=("$clave")
}

pid_get() {
    eval "printf '%s' \"\${PID_$1-}\""
}

pid_clear() {
    eval "unset PID_$1"
}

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
            *) echo "Esta demo levanta todos los nodos en esta máquina: [nodo_$id] debe usar host 127.0.0.1." >&2; exit 2 ;;
        esac
        IDS+=("$id")
        PUERTO_CLIENTES[$id]="$clientes"
        PUERTO_CONTROL[$id]="$control"
    done
    # shellcheck disable=SC2207
    IDS=($(printf '%s\n' "${IDS[@]}" | sort -rn))
    PUERTO_PAGOS="$(ini_valor servidor_pagos puerto "$CONFIG")"; PUERTO_PAGOS="${PUERTO_PAGOS:-9001}"
    PUERTO_MAIL="$(ini_valor servidor_mail puerto "$CONFIG")"; PUERTO_MAIL="${PUERTO_MAIL:-9002}"

    lista="$(ini_valor cartelera eventos "$CONFIG" | tr ',' ' ')"
    if [ -z "${lista// /}" ]; then
        EVENTOS=(1)
        eval "CAPACIDAD_1=200"
    else
        for id in $lista; do
            case "$id" in
                '' | *[!0-9]*) echo "Identificador de evento inválido en [cartelera]: '$id'" >&2; exit 2 ;;
            esac
            local filas cols
            filas="$(ini_valor "evento_$id" filas "$CONFIG")"
            cols="$(ini_valor "evento_$id" asientos_por_fila "$CONFIG")"
            if [ -z "$filas" ] || [ -z "$cols" ]; then
                echo "Falta filas o asientos_por_fila en [evento_$id] de $CONFIG." >&2
                exit 2
            fi
            EVENTOS+=("$id")
            eval "CAPACIDAD_${id}=\$((filas * cols))"
        done
    fi
}

# Capacidad (asientos) del evento `$1` leída del INI.
capacidad_evento() {
    eval "printf '%s' \"\${CAPACIDAD_$1-0}\""
}

# Cantidad de clientes para sobrecargar el evento de capacidad `$1` (> butacas).
# Con cluster_5_nodos.ini: evento 1 → 240, evento 2 → 160 (~400 en paralelo).
clientes_sobrecarga() {
    local cap="$1" pedidos tope
    tope=$((cap + 40))
    pedidos="$CLIENTES_POR_EVENTO"
    if [ "$pedidos" -le "$cap" ]; then
        pedidos="$tope"
    fi
    echo "$pedidos"
}

mostrar_topologia() {
    local id
    echo "Archivo de configuración: $CONFIG"
    echo "Cluster de ${#IDS[@]} nodo(s); el de mayor id (nodo ${IDS[0]}) es el líder inicial:"
    for id in $(printf '%s\n' "${IDS[@]}" | sort -n); do
        echo "  nodo $id: clientes en 127.0.0.1:${PUERTO_CLIENTES[$id]}, control en 127.0.0.1:${PUERTO_CONTROL[$id]}"
    done
    echo -n "Cartelera:"
    for id in "${EVENTOS[@]}"; do
        echo -n " evento $id ($(capacidad_evento "$id") asientos)"
    done
    echo
    echo "Procesador de pagos en el puerto $PUERTO_PAGOS y servicio de mail en el $PUERTO_MAIL."
}

puerto_del_nodo() { echo "${PUERTO_CLIENTES[$1]:-}"; }

nodo_del_puerto() {
    local id
    for id in "${IDS[@]}"; do
        [ "${PUERTO_CLIENTES[$id]}" = "$1" ] && { echo "$id"; return; }
    done
}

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

iniciar_visor_peticiones() {
    [ "$PETICIONES" -eq 1 ] || return
    (
        tail -q -n 0 -F "$DEMO"/logs/nodo_*.log 2>/dev/null \
            | grep --line-buffered '^\[petición\]' \
            | sed -u "s/^\[petición\] /${MAGENTA}   ▸ /; s/\$/${RESET}/"
    ) &
    pid_set visor $!
}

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
    "$BIN/nodo_backend" --config "$CONFIG" --id "$id" --dir-datos "$DEMO/datos" --trazar \
        >"$DEMO/logs/nodo_$id.log" 2>&1 &
    pid_set "nodo$id" $!
}

as_escapar() { printf '%s' "$1" | sed 's/\\/\\\\/g; s/"/\\"/g'; }
sh_escapar() { printf "'%s'" "$(printf '%s' "$1" | sed "s/'/'\\\\''/g")"; }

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
            nota "$titulo corre en segundo plano; log en target/demo_multiples_eventos/logs/${clave}.out"
        fi
    else
        "$@" >"$DEMO/logs/${clave}.out" 2>&1 &
        pid_set "$clave" $!
        nota "$titulo corre en segundo plano (sin Terminal gráfica); log en target/demo_multiples_eventos/logs/${clave}.out"
    fi
}

iniciar_pagos() {
    local titulo="Mock Pagos"
    local latencia="80"
    case " $* " in
        *" --forzar-rechazo "*) titulo="Mock Pagos (rechazo forzado)" ;;
        *" --latencia-ms "*) titulo="Mock Pagos (latencia extendida)"; latencia="" ;;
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

esperar_lider() {
    local limite=$(($(date +%s) + $1)) puerto
    while [ "$(date +%s)" -lt "$limite" ]; do
        puerto="$(puerto_lider)"
        if [ -n "$puerto" ]; then echo "$puerto"; return; fi
        sleep 0.3
    done
}

mostrar_pedido() {
    cmd "echo '$2'  # → 127.0.0.1:$1"
    RESPUESTA="$(pedir "$1" "$2")"
    echo "$RESPUESTA"
}

# Valor numérico de la primera aparición de una clave en un JSON (por la entrada estándar).
numero_json() { grep -o "\"$1\":[0-9]*" | head -1 | cut -d: -f2; }

# Entradas vendidas del evento 1, según el nodo `$1` (misma métrica que demo.sh paso 6).
vendidas() { pedir "$1" '{"tipo":"ConsultarAnalytics"}' | numero_json entradas_vendidas; }

# Extrae entradas_vendidas del bloque de analytics cuyo evento_id es `$2`.
vendidas_evento() {
    local puerto="$1" evento_id="$2" json
    json="$(pedir "$puerto" '{"tipo":"ConsultarAnalytics"}')"
    printf '%s' "$json" | awk -v id="$evento_id" '
        {
            while (match($0, /"evento_id":[0-9]+/)) {
                bloque = substr($0, RSTART)
                if (match(bloque, "\"evento_id\":" id "[^}]*\"entradas_vendidas\":[0-9]+")) {
                    fragmento = substr(bloque, RSTART, RLENGTH)
                    sub(/.*"entradas_vendidas":/, "", fragmento)
                    print fragmento
                    exit
                }
                $0 = substr($0, RSTART + 1)
            }
        }'
}

preparar() {
    titulo "PREPARACIÓN: mocks, analytics y cluster de ${#IDS[@]} nodo(s)"
    nota "Se abren tres ventanas: Mock Pagos, Mock Mail y Cliente Analytics."
    nota "Después se levantan los nodos. Cada evento de la cartelera tiene su propio WAL."
    mostrar_topologia

    if [ "$COMPILAR" -eq 1 ]; then
        echo "Compilando (release)..."
        (cd "$RAIZ" && cargo build --release --bins 2>&1 | tail -1)
    fi
    for binario in nodo_backend mock_pagos mock_mail cliente_carga cliente_analytics; do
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
    echo "Ventanas abiertas: Mock Pagos ($PUERTO_PAGOS) y Mock Mail ($PUERTO_MAIL)."

    for id in "${IDS[@]}"; do iniciar_nodo "$id"; done
    iniciar_visor_peticiones
    echo "Esperando la elección de líder..."
    local lider
    lider="$(esperar_lider 40)"
    if [ -z "$lider" ]; then
        mal "el cluster no eligió líder"
        exit 1
    fi
    echo
    for id in $(printf '%s\n' "${IDS[@]}" | sort -n); do
        local puerto respuesta rol
        puerto="$(puerto_del_nodo "$id")"
        respuesta="$(pedir "$puerto" '{"tipo":"ConsultarEstado"}')"
        if grep -q '"es_lider":true' <<<"$respuesta"; then rol="LÍDER"; else rol="réplica"; fi
        echo "  nodo $id, clientes en 127.0.0.1:$puerto: $rol"
    done
    ok "cluster de ${#IDS[@]} nodo(s) levantado, líder en el puerto $lider (nodo $(nodo_del_puerto "$lider"))"

    iniciar_analytics
    echo "Ventana abierta: Cliente Analytics (sigue al líder solo)."
}

# --- Escenarios ----------------------------------------------------------------------------

escenario_compras_eventos_distintos() {
    titulo "ESCENARIO: compras concurrentes en eventos distintos"
    if [ "${#EVENTOS[@]}" -lt 2 ]; then
        mal "hace falta al menos 2 eventos en [cartelera] (hay ${#EVENTOS[@]})"
        return
    fi

    local lider evento antes despues salida pid_carga
    lider="$(puerto_lider)"
    if [ -z "$lider" ]; then
        mal "no hay líder para correr la carga"
        return
    fi

    nota "Se lanzan ${#EVENTOS[@]} ráfagas en paralelo (una por evento), cada una con"
    nota "$CLIENTES_POR_EVENTO clientes comprando asientos distintos dentro de su evento."
    nota "Los WAL son independientes por evento: no debe haber colisiones entre sí."
    mostrar_pedido "$lider" '{"tipo":"ListarEventos"}'
    pausa

    for evento in "${EVENTOS[@]}"; do
        antes="$(vendidas_evento "$lider" "$evento")"
        antes="${antes:-0}"
        eval "ANTES_EVENTO_${evento}=\$antes"
        echo "Evento $evento: entradas vendidas antes = $antes"
    done

    for evento in "${EVENTOS[@]}"; do
        cmd "cliente_carga --escenario compras-distintas --evento $evento --clientes $CLIENTES_POR_EVENTO --direccion 127.0.0.1:$lider &"
        "$BIN/cliente_carga" \
            --escenario compras-distintas \
            --evento "$evento" \
            --clientes "$CLIENTES_POR_EVENTO" \
            --direccion "127.0.0.1:$lider" \
            >"$DEMO/logs/carga_evento_$evento.out" 2>&1 &
        pid_set "carga$evento" $!
    done

    for evento in "${EVENTOS[@]}"; do
        pid_carga="$(pid_get "carga$evento")"
        wait "$pid_carga"
        salida=$?
        echo
        echo "${NEGRITA}--- Resultado evento $evento ---${RESET}"
        cat "$DEMO/logs/carga_evento_$evento.out"
        if [ "$salida" -eq 0 ]; then
            ok "evento $evento: carga consistente ($CLIENTES_POR_EVENTO clientes)"
        else
            mal "evento $evento: carga inconsistente o con errores (código $salida)"
        fi
        pid_clear "carga$evento"
    done

    # Espera a que venza el TTL de la foto cacheada de analytics (250 ms por defecto).
    sleep 0.35
    echo
    nota "Verificación de inventario por evento (analytics del líder):"
    for evento in "${EVENTOS[@]}"; do
        eval "antes=\${ANTES_EVENTO_${evento}-0}"
        despues="$(vendidas_evento "$lider" "$evento")"
        despues="${despues:-0}"
        echo "  evento $evento: $antes → $despues (esperadas +$CLIENTES_POR_EVENTO)"
        if [ "$((despues - antes))" -eq "$CLIENTES_POR_EVENTO" ]; then
            ok "evento $evento: se vendieron exactamente $CLIENTES_POR_EVENTO entradas más"
        else
            mal "evento $evento: se esperaban +$CLIENTES_POR_EVENTO y hubo $antes → $despues"
        fi
    done
    mostrar_pedido "$lider" '{"tipo":"ListarEventos"}'
    pausa
}

escenario_sobrecarga_aleatoria() {
    titulo "ESCENARIO: sobrecarga con asientos aleatorios (más clientes que butacas)"
    if [ "${#EVENTOS[@]}" -lt 1 ]; then
        mal "no hay eventos en la cartelera"
        return
    fi

    local lider evento capacidad clientes antes despues salida pid_carga delta total_clientes
    lider="$(puerto_lider)"
    if [ -z "$lider" ]; then
        mal "no hay líder para correr la carga"
        return
    fi

    nota "Por cada evento: más clientes que asientos; cada uno elige butaca al azar (1..capacidad)."
    nota "Las ráfagas corren en paralelo (tormenta apilada entre eventos)."
    nota "Tope de éxitos por evento = capacidad (sin sobreventa)."
    mostrar_pedido "$lider" '{"tipo":"ListarEventos"}'
    pausa

    total_clientes=0
    for evento in "${EVENTOS[@]}"; do
        capacidad="$(capacidad_evento "$evento")"
        clientes="$(clientes_sobrecarga "$capacidad")"
        antes="$(vendidas_evento "$lider" "$evento")"
        antes="${antes:-0}"
        eval "ANTES_EVENTO_${evento}=\$antes"
        eval "CLIENTES_EVENTO_${evento}=\$clientes"
        eval "CAP_EVENTO_${evento}=\$capacidad"
        total_clientes=$((total_clientes + clientes))
        echo "Evento $evento: capacidad=$capacidad, clientes=$clientes (> butacas), vendidas antes=$antes"
        if [ "$clientes" -le "$capacidad" ]; then
            mal "evento $evento: se esperaban más clientes que butacas ($clientes ≤ $capacidad)"
            return
        fi
    done
    nota "Clientes concurrentes apilados (suma de ráfagas): $total_clientes"

    for evento in "${EVENTOS[@]}"; do
        eval "clientes=\${CLIENTES_EVENTO_${evento}}"
        eval "capacidad=\${CAP_EVENTO_${evento}}"
        cmd "cliente_carga --escenario compras-aleatorias --evento $evento --clientes $clientes --capacidad $capacidad --timeout-ms 120000 --direccion 127.0.0.1:$lider &"
        "$BIN/cliente_carga" \
            --escenario compras-aleatorias \
            --evento "$evento" \
            --clientes "$clientes" \
            --capacidad "$capacidad" \
            --timeout-ms 120000 \
            --direccion "127.0.0.1:$lider" \
            >"$DEMO/logs/carga_aleatoria_evento_$evento.out" 2>&1 &
        pid_set "carga$evento" $!
    done

    for evento in "${EVENTOS[@]}"; do
        pid_carga="$(pid_get "carga$evento")"
        wait "$pid_carga"
        salida=$?
        echo
        echo "${NEGRITA}--- Resultado evento $evento ---${RESET}"
        cat "$DEMO/logs/carga_aleatoria_evento_$evento.out"
        if [ "$salida" -eq 0 ]; then
            ok "evento $evento: sobrecarga aleatoria consistente (sin sobreventa ni errores de red)"
        else
            mal "evento $evento: sobrecarga inconsistente (código $salida)"
        fi
        pid_clear "carga$evento"
    done

    # Deja asentar réplicas/analytics antes de leer inventario.
    sleep 1
    echo
    nota "Verificación de inventario: vendidas nuevas ≤ capacidad de cada evento:"
    for evento in "${EVENTOS[@]}"; do
        eval "antes=\${ANTES_EVENTO_${evento}-0}"
        eval "capacidad=\${CAP_EVENTO_${evento}}"
        despues="$(vendidas_evento "$lider" "$evento")"
        despues="${despues:-0}"
        delta=$((despues - antes))
        echo "  evento $evento: $antes → $despues (Δ=$delta, capacidad=$capacidad)"
        if [ "$delta" -ge 0 ] && [ "$delta" -le "$capacidad" ]; then
            ok "evento $evento: Δ vendidas=$delta ≤ capacidad=$capacidad (sin sobreventa)"
        else
            mal "evento $evento: Δ vendidas=$delta fuera de [0, $capacidad]"
        fi
        if [ "$delta" -eq 0 ]; then
            aviso "evento $evento: no se vendió ninguna entrada (azar extremo o fallo previo)"
        fi
    done
    mostrar_pedido "$lider" '{"tipo":"ListarEventos"}'
    pausa
}

# Equivalente modular del paso 6 de demo.sh: ventas previas en el líder, compra en
# vuelo con mock_pagos lento y kill -9; el nuevo líder reconcilia la huérfana.
escenario_recuperacion_compra_huerfana() {
    titulo "ESCENARIO: recuperación de compra huérfana (caída del líder a mitad del cobro)"
    nota "1) Se concretan ventas en el líder (estado previo replicable)."
    nota "2) mock_pagos con 2 s de latencia + compra en vuelo [195, 196] + kill -9 al líder."
    nota "3) Elección de nuevo líder y reconciliación de la reserva huérfana (solo_consulta)."
    if [ "${#IDS[@]}" -lt 2 ]; then
        aviso "el cluster tiene un solo nodo: no hay otro que pueda ocupar el lugar del líder"
        return
    fi

    local lider nodo inicio nuevo segundos ahora esperado_con_huerfana vendidas_antes
    local evento_principal=1 asientos_huerfanos='[195,196]' delta_huerfana=2
    local otro="" id puerto

    lider="$(puerto_lider_evento "$evento_principal")"
    [ -n "$lider" ] || lider="$(puerto_lider)"
    if [ -z "$lider" ]; then
        mal "no hay líder para el escenario de compra huérfana"
        return
    fi
    nodo="$(nodo_del_puerto "$lider")"

    # --- Ventas previas en el líder (requisito: estado con ventas antes de la caída) ---
    nota "Ventas previas en el líder (nodo $nodo, puerto $lider) antes de simular la caída:"
    mostrar_pedido "$lider" '{"tipo":"ListarEventos"}'
    pausa

    nota "Compra confirmada en evento 1 (asientos [1, 2, 3]):"
    mostrar_pedido "$lider" '{"tipo":"ReservarAsientos","evento_id":1,"asientos":[1,2,3],"cliente_id":7,"email":"hincha@fi.uba.ar"}'
    if [ "${#EVENTOS[@]}" -ge 2 ]; then
        nota "Compra confirmada en evento 2 (asientos [1, 2]):"
        mostrar_pedido "$lider" '{"tipo":"ReservarAsientos","evento_id":2,"asientos":[1,2],"cliente_id":9,"email":"festival@fi.uba.ar"}'
    fi
    sleep 0.5

    vendidas_antes="$(vendidas_evento "$lider" "$evento_principal")"
    vendidas_antes="${vendidas_antes:-0}"
    if [ "$vendidas_antes" -lt 1 ]; then
        mal "no quedaron ventas previas en el líder (evento $evento_principal: $vendidas_antes)"
        return
    fi
    ok "líder con ventas previas en evento $evento_principal: $vendidas_antes entradas"
    echo "Líder actual: nodo $nodo (puerto $lider), evento $evento_principal con $vendidas_antes vendidas."
    pausa

    # --- Compra en vuelo + caída del líder ---
    nota "[MOCK PAGOS] Reiniciando mock_pagos con --latencia-ms 2000 para interceptar la compra en vuelo..."
    detener pagos
    iniciar_pagos --latencia-ms 2000
    sleep 1

    nota "Disparando compra en vuelo de asientos $asientos_huerfanos al líder (nodo $nodo)..."
    pedir "$lider" "{\"tipo\":\"ReservarAsientos\",\"evento_id\":$evento_principal,\"asientos\":$asientos_huerfanos,\"cliente_id\":50,\"email\":\"failover@fi.uba.ar\"}" >/dev/null 2>&1 &
    local pid_compra=$!
    sleep 0.5

    cmd "kill -9 $(pid_get "nodo$nodo")   # el líder cae a mitad del cobro"
    kill -9 "$(pid_get "nodo$nodo")" 2>/dev/null
    wait "$(pid_get "nodo$nodo")" 2>/dev/null
    pid_clear "nodo$nodo"
    wait "$pid_compra" 2>/dev/null || true

    inicio=$(date +%s)
    nuevo="$(esperar_lider_evento "$evento_principal" 40 "$lider")"
    if [ -z "$nuevo" ]; then
        mal "no se eligió un nuevo líder para el evento $evento_principal"
        detener pagos
        iniciar_pagos
        return
    fi
    segundos=$(( $(date +%s) - inicio ))
    printf 'Nuevo líder: nodo %s (puerto %s), elegido en ~%s s.\n' "$(nodo_del_puerto "$nuevo")" "$nuevo" "$segundos"
    ok "el cluster eligió un nuevo líder sin intervención (nodo $(nodo_del_puerto "$nuevo"))"

    # Importante: NO reiniciar mock_pagos todavía. El nuevo líder publica Rol=Líder
    # antes de terminar la barrera (SyncWal + ResolutorHuerfanas). El resolutor
    # consulta con solo_consulta y mock_pagos aún tiene 2 s de latencia; si
    # matamos el mock ahora, borramos el caché de idempotencia (TX de la compra
    # en vuelo) y la consulta falla como Incierto → asientos quedan reservados.
    esperado_con_huerfana=$((vendidas_antes + delta_huerfana))
    nota "Esperando barrera de promoción (ResolutorHuerfanas + solo_consulta, latencia 2 s)..."
    nota "mock_pagos sigue vivo con el caché de la compra en vuelo."
    local limite_espera=$(($(date +%s) + 25)) nodo_nuevo
    nodo_nuevo="$(nodo_del_puerto "$nuevo")"
    ahora="$(vendidas_evento "$nuevo" "$evento_principal")"
    ahora="${ahora:-0}"
    while [ "$(date +%s)" -lt "$limite_espera" ] && [ "$ahora" -lt "$esperado_con_huerfana" ]; do
        if grep -q '\[FAILOVER\] Huérfanas resueltas' "$DEMO/logs/nodo_${nodo_nuevo}.log" 2>/dev/null; then
            # El resolutor ya imprimió; damos un instante a que el motor asiente.
            sleep 0.3
            ahora="$(vendidas_evento "$nuevo" "$evento_principal")"
            ahora="${ahora:-0}"
            break
        fi
        sleep 0.4
        ahora="$(vendidas_evento "$nuevo" "$evento_principal")"
        ahora="${ahora:-0}"
    done

    for id in "${IDS[@]}"; do
        puerto="${PUERTO_CLIENTES[$id]}"
        [ "$puerto" != "$nuevo" ] && [ "$puerto" != "$lider" ] && otro="$puerto"
    done
    if [ -n "$otro" ]; then
        nota "Los demás nodos ya redirigen escrituras y analytics al nuevo líder:"
        mostrar_pedido "$otro" '{"tipo":"ConsultarAnalytics"}'
        pausa
    fi

    nota "¿El nuevo líder conservó las ventas anteriores Y confirmó la compra en vuelo $asientos_huerfanos?"
    ahora="$(vendidas_evento "$nuevo" "$evento_principal")"
    ahora="${ahora:-0}"
    echo "Entradas vendidas (evento $evento_principal) vistas por el nuevo líder: $ahora"
    echo "  (antes de la caída: $vendidas_antes; +$delta_huerfana de la compra en vuelo = $esperado_con_huerfana)."
    if grep -q '\[FAILOVER\] Huérfanas resueltas' "$DEMO/logs/nodo_${nodo_nuevo}.log" 2>/dev/null; then
        grep '\[FAILOVER\] Huérfanas resueltas' "$DEMO/logs/nodo_${nodo_nuevo}.log" | tail -1
    fi
    if [ "$ahora" = "$esperado_con_huerfana" ]; then
        ok "failover completo: ventas previas conservadas y compra huérfana confirmada (solo_consulta)"
    elif [ "$ahora" = "$vendidas_antes" ]; then
        ok "las ventas previas se conservaron tras el failover ($ahora)"
        aviso "la compra en vuelo aún no figura confirmada (esperadas $esperado_con_huerfana)"
    else
        aviso "ventas tras failover: $ahora (esperadas: $esperado_con_huerfana)"
    fi

    mostrar_pedido "$nuevo" '{"tipo":"ListarEventos"}'

    # Recién ahora restauramos latencia normal (el caché de idempotencia ya no hace falta).
    nota "[MOCK PAGOS] Restaurando mock_pagos con latencia normal (80 ms)..."
    detener pagos
    iniciar_pagos
    pausa
}

reportes() {
    titulo "REPORTES IMPOSITIVOS (MULTI-EVENTO)"
    nota "Proceso diario (ventas por evento con su precio) y proceso mensual (operaciones de pago):"
    cmd "reporte_batch --tipo diario --fecha $(date -u +%F) --dir target/demo_multiples_eventos/datos"
    "$BIN/reporte_batch" --tipo diario --fecha "$(date -u +%F)" --dir "$DEMO/datos"
    echo
    cmd "reporte_batch --tipo mensual --periodo $(date -u +%Y-%m) --dir target/demo_multiples_eventos/datos"
    "$BIN/reporte_batch" --tipo mensual --periodo "$(date -u +%Y-%m)" --dir "$DEMO/datos"
    pausa
}

resumen_final() {
    local linea
    titulo "RESUMEN"
    for linea in "${RESUMEN[@]}"; do
        echo "  $linea"
    done
    echo
    echo "  Verificaciones correctas: $OKS | fallidas: $MALOS | avisos: $AVISOS"
    [ "$MALOS" -eq 0 ]
}

# --- Main ----------------------------------------------------------------------------------

cargar_topologia

preparar
pausa

case "$ESCENARIO" in
    compras-eventos-distintos)
        escenario_compras_eventos_distintos
        ;;
    sobrecarga-aleatoria)
        escenario_sobrecarga_aleatoria
        ;;
    recuperacion-compra-huerfana)
        escenario_recuperacion_compra_huerfana
        ;;
    *)
        echo "Escenario desconocido: $ESCENARIO (usar --listar)" >&2
        exit 2
        ;;
esac

reportes
resumen_final
