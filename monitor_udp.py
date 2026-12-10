"""Comprueba periódicamente si un nodo registrado responde por UDP."""

import argparse
import socket
import time
from datetime import datetime, timezone

from agente_udp import CONSULTA, MAX_DATAGRAMA, PUERTO_UDP, RESPUESTA

ESPERA_SEGUNDOS = 1
INTENTOS = 3
INTERVALO_SEGUNDOS = 3


def recibir_activo(cliente):
    limite = time.monotonic() + ESPERA_SEGUNDOS
    while (restante := limite - time.monotonic()) > 0:
        cliente.settimeout(restante)
        if cliente.recv(MAX_DATAGRAMA) == RESPUESTA:
            return True
    return False


def responde_nodo(host, puerto):
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as cliente:
        # En UDP, connect fija el destino y filtra los datagramas recibidos.
        cliente.connect((host, puerto))
        for _ in range(INTENTOS):
            try:
                cliente.send(CONSULTA)
                if recibir_activo(cliente):
                    return True
            except (TimeoutError, ConnectionError):
                continue
    return False


def consultar_nodo(nodo_id, host, puerto=PUERTO_UDP):
    activo = responde_nodo(host, puerto)
    return {
        "nodo_id": nodo_id,
        "estado": "En línea" if activo else "Sin respuesta",
        "ultima_comprobacion": datetime.now(timezone.utc).isoformat(timespec="seconds"),
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--nodo", required=True, help="Identificador del nodo registrado.")
    parser.add_argument("--host", default="127.0.0.1", help="Dirección IPv4 o nombre del agente.")
    parser.add_argument("--puerto", type=int, default=PUERTO_UDP)
    parser.add_argument("--una-vez", action="store_true", help="Consulta un solo ciclo y termina.")
    args = parser.parse_args()
    if not 1 <= args.puerto <= 65535:
        parser.error("--puerto debe estar entre 1 y 65535.")

    try:
        while True:
            resultado = consultar_nodo(args.nodo, args.host, args.puerto)
            print(
                f"{resultado['ultima_comprobacion']} | "
                f"{resultado['nodo_id']} | {resultado['estado']}",
                flush=True,
            )
            if args.una_vez:
                break
            time.sleep(INTERVALO_SEGUNDOS)
    except KeyboardInterrupt:
        print("\nMonitor UDP detenido.")
    except OSError as error:
        parser.exit(1, f"No se pudo consultar el nodo. {error}\n")


if __name__ == "__main__":
    main()
