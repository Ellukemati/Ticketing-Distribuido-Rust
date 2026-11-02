#!/usr/bin/env bash
# Script para activar los hooks de git en Linux/Unix

set -e

HOOK_SRC="../../scripts/pre-commit"
HOOK_DEST=".git/hooks/pre-commit"

if [ ! -d ".git" ]; then
    echo "❌ ERROR: No se encontró el directorio .git. Ejecutá este script desde la raíz del repo."
    exit 1
fi

chmod +x scripts/pre-commit
ln -sf "$HOOK_SRC" "$HOOK_DEST"
chmod +x "$HOOK_DEST"

echo "✅ Hook de pre-commit instalado en $HOOK_DEST"

