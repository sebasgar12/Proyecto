"""Envía alertas manuales o detecta cambios de archivos en una carpeta local."""

import argparse
import json
import math
import os
import socket
import stat
import sys
import time
from collections import deque
from pathlib import Path

PUERTO_TCP = 5000
MAX_LINEA = 4096  # El protocolo cuenta los bytes del JSON y el salto de línea.
ESPERA_SEGUNDOS = 5
MAX_ALERTAS_PENDIENTES = 1000


class CoordinadorInaccesible(OSError):
    """La conexión no se abrió y el agente todavía puede intentar el envío."""


def preparar_alerta(nodo_id, tipo, descripcion):
    alerta = {
        "nodo_id": nodo_id.strip(),
        "tipo": tipo.strip(),
        "descripcion": descripcion.strip(),
    }
    for campo, valor in alerta.items():
        if not valor:
            raise ValueError(f"{campo} debe tener texto.")
    linea = (json.dumps(alerta, ensure_ascii=False) + "\n").encode("utf-8")
    if len(linea) > MAX_LINEA:
        raise ValueError(f"La alerta excede el máximo de {MAX_LINEA} bytes.")
    return linea


def leer_respuesta(lector):
    linea = lector.readline(MAX_LINEA + 1)
    if not linea:
        raise ValueError("El coordinador cerró la conexión antes de responder.")
    if len(linea) > MAX_LINEA or not linea.endswith(b"\n"):
        raise ValueError("La respuesta del coordinador está incompleta o excede el límite.")

    try:
        respuesta = json.loads(linea.decode("utf-8"))
    except (ValueError, RecursionError) as error:
        raise ValueError("La respuesta del coordinador no contiene JSON UTF-8 válido.") from error

    if not isinstance(respuesta, dict):
        raise ValueError("La respuesta del coordinador debe ser un objeto JSON.")
    if isinstance(respuesta.get("error"), str):
        return respuesta
    folio = respuesta.get("folio")
    if type(folio) is not int or folio < 1:
        raise ValueError("La respuesta del coordinador no contiene un folio válido.")
    return respuesta


def reportar_alerta(host, puerto, linea):
    try:
        conexion = socket.create_connection((host, puerto), timeout=ESPERA_SEGUNDOS)
    except OSError as error:
        raise CoordinadorInaccesible(f"No se pudo conectar a {host}:{puerto}. {error}") from error

    try:
        with conexion, conexion.makefile("rb") as lector:
            # Se envía una vez. Si se pierde el acuse, el registro podría existir.
            conexion.sendall(linea)
            respuesta = leer_respuesta(lector)
    except (OSError, ValueError) as error:
        print(f"No se pudo confirmar el registro. {error}", file=sys.stderr)
        return 1

    if "error" in respuesta:
        print(f"El coordinador rechazó la alerta. Código {respuesta['error']}.", file=sys.stderr)
        return 1

    print(f"Alerta registrada. Folio {respuesta['folio']}.", flush=True)
    return 0


def estado_carpeta(carpeta):
    archivos = {}
    with os.scandir(carpeta) as entradas:
        for entrada in entradas:
            try:
                datos = entrada.stat(follow_symlinks=False)
            except FileNotFoundError:
                continue  # El archivo desapareció durante la lectura del directorio.
            if stat.S_ISREG(datos.st_mode):
                archivos[entrada.name] = (datos.st_mtime_ns, datos.st_size, datos.st_ino)
    return archivos


def cambios_carpeta(anterior, actual):
    for nombre in sorted(anterior.keys() | actual.keys()):
        if nombre not in anterior:
            yield "archivo_creado", f"Archivo creado: {nombre}"
        elif nombre not in actual:
            yield "archivo_eliminado", f"Archivo eliminado: {nombre}"
        elif actual[nombre] != anterior[nombre]:
            yield "archivo_modificado", f"Archivo modificado: {nombre}"


def vigilar_carpeta(carpeta, nodo, host, puerto, intervalo):
    anterior = estado_carpeta(carpeta)
    pendientes = deque()
    print(f"Vigilando {carpeta} como {nodo} cada {intervalo:g} s.", flush=True)
    while True:
        time.sleep(intervalo)
        try:
            actual = estado_carpeta(carpeta)
        except OSError as error:
            # Se conserva la última lectura para que un fallo no simule eliminaciones.
            print(f"No se pudo leer la carpeta vigilada. {error}", file=sys.stderr)
        else:
            omitidas = 0
            for tipo, descripcion in cambios_carpeta(anterior, actual):
                if len(pendientes) >= MAX_ALERTAS_PENDIENTES:
                    omitidas += 1
                    continue
                try:
                    pendientes.append(preparar_alerta(nodo, tipo, descripcion))
                except ValueError as error:
                    print(f"No se pudo preparar la alerta. {error}", file=sys.stderr)
            if omitidas:
                print(f"Cola llena. Se omitieron {omitidas} alertas nuevas.", file=sys.stderr)
            anterior = actual

        while pendientes:
            try:
                reportar_alerta(host, puerto, pendientes[0])
            except CoordinadorInaccesible as error:
                print(f"{error} Alertas en espera: {len(pendientes)}.", file=sys.stderr)
                break
            # Si el envío empezó, volver a intentarlo podría duplicar la incidencia.
            pendientes.popleft()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--host", default="127.0.0.1", help="Dirección del coordinador.")
    parser.add_argument("--puerto", type=int, default=PUERTO_TCP)
    parser.add_argument("--nodo", required=True, help="Identificador del equipo que reporta.")
    parser.add_argument("--tipo", default="prueba", help="Tipo de alerta manual.")
    parser.add_argument("--vigilar", type=Path, help="Carpeta local donde se buscan cambios.")
    parser.add_argument("--intervalo", type=float, default=2, help="Segundos entre lecturas de la carpeta.")
    parser.add_argument("descripcion", nargs="?", help="Descripción de una alerta manual.")
    args = parser.parse_args()
    if (args.vigilar is None) == (args.descripcion is None):
        parser.error("Indica una descripción manual o una carpeta con --vigilar.")
    if not 1 <= args.puerto <= 65535:
        parser.error("--puerto debe estar entre 1 y 65535.")
    if not args.nodo.strip():
        parser.error("--nodo debe tener texto.")

    if args.vigilar is not None:
        if not math.isfinite(args.intervalo) or args.intervalo <= 0:
            parser.error("--intervalo debe ser un número positivo y finito.")
        try:
            vigilar_carpeta(args.vigilar, args.nodo, args.host, args.puerto, args.intervalo)
        except KeyboardInterrupt:
            print("\nVigilancia detenida.")
            return 0
        except OSError as error:
            print(f"No se pudo iniciar la vigilancia. {error}", file=sys.stderr)
            return 1

    try:
        linea = preparar_alerta(args.nodo, args.tipo, args.descripcion)
    except ValueError as error:
        parser.error(str(error))
    try:
        return reportar_alerta(args.host, args.puerto, linea)
    except CoordinadorInaccesible as error:
        print(error, file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
