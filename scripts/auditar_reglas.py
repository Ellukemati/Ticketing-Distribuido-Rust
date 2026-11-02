#!/usr/bin/env python3
"""
Script de auditoría estricta para el TP de Programación Concurrente (FIUBA).
Verifica:
1. Regla de oro de la cátedra: máximo 1 struct o enum por archivo .rs en src/.
2. Prohibición estricta de bloques o funciones 'unsafe' en src/.
"""

import os
import re
import sys

def verificar_unsafe():
    errores = []
    unsafe_pattern = re.compile(r"\bunsafe(\s*\{|\s+fn|\s+impl|\s+trait)")
    
    for root, _, files in os.walk("src"):
        for f in files:
            if f.endswith(".rs"):
                path = os.path.join(root, f)
                with open(path, "r", encoding="utf-8") as fh:
                    for num_linea, linea in enumerate(fh, start=1):
                        # Ignorar directivas del compilador como #![deny(unsafe_code)]
                        if "unsafe_code" in linea:
                            continue
                        if unsafe_pattern.search(linea):
                            errores.append(f"{path}:{num_linea}: {linea.strip()}")
    return errores

def verificar_un_struct_enum_por_archivo():
    errores = []
    struct_enum_regex = re.compile(
        r"^\s*(?:pub(?:\([^\)]+\))?\s+)?(?:struct|enum)\s+([A-Za-z0-9_]+)",
        re.MULTILINE
    )

    for root, _, files in os.walk("src"):
        for f in files:
            if f.endswith(".rs"):
                path = os.path.join(root, f)
                with open(path, "r", encoding="utf-8") as fh:
                    content = fh.read()
                # Eliminar comentarios de línea y de bloque
                clean_content = re.sub(r"//.*", "", content)
                clean_content = re.sub(r"/\*.*?\*/", "", clean_content, flags=re.DOTALL)
                
                matches = struct_enum_regex.findall(clean_content)
                if len(matches) > 1:
                    errores.append(f"{path}: define {len(matches)} tipos ({', '.join(matches)})")
    return errores

def main():
    hubo_errores = False

    print("🔍 [Auditoría] Verificando ausencia total de 'unsafe'...")
    errores_unsafe = verificar_unsafe()
    if errores_unsafe:
        print("❌ Se encontraron usos de 'unsafe':")
        for err in errores_unsafe:
            print(f"   {err}")
        hubo_errores = True
    else:
        print("   ✅ Cero 'unsafe' en src/.")

    print("🔍 [Auditoría] Verificando regla '1 struct o enum por archivo'...")
    errores_tipos = verificar_un_struct_enum_por_archivo()
    if errores_tipos:
        print("❌ Violaciones a la regla de 1 tipo por archivo:")
        for err in errores_tipos:
            print(f"   {err}")
        hubo_errores = True
    else:
        print("   ✅ Todos los archivos en src/ cumplen '1 struct/enum por archivo'.")

    if hubo_errores:
        sys.exit(1)
    print("🎯 ¡Auditoría de reglas de cátedra completada con éxito!")

if __name__ == "__main__":
    main()

