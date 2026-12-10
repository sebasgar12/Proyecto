"""Responde consultas de disponibilidad del coordinador por UDP."""

import argparse
import socket

PUERTO_UDP = 5001
CONSULTA = b"ESTADO"
RESPUESTA = b"ACTIVO"
MAX_DATAGRAMA = 1024


def atender_consultas(servidor):
    while True:
        try:
            datos, direccion = servidor.recvfrom(MAX_DATAGRAMA)
            if datos == CONSULTA:
                servidor.sendto(RESPUESTA, direccion)
        except ConnectionResetError:
            # En Windows puede notificarse que el cliente UDP ya cerró su puerto.
            continue


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--host", default="127.0.0.1", help="Dirección local de escucha.")
    parser.add_argument("--puerto", type=int, default=PUERTO_UDP)
    args = parser.parse_args()
    if not 0 <= args.puerto <= 65535:
        parser.error("--puerto debe estar entre 0 y 65535.")

    try:
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as servidor:
            servidor.bind((args.host, args.puerto))
            host, puerto = servidor.getsockname()
            print(f"Agente UDP escuchando en {host}:{puerto}", flush=True)
            atender_consultas(servidor)
    except KeyboardInterrupt:
        print("\nAgente UDP detenido.")
    except OSError as error:
        parser.exit(1, f"Error en el agente UDP. {error}\n")


if __name__ == "__main__":
    main()
