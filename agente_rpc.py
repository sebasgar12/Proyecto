"""Publica el diagnóstico de solo lectura del agente mediante XML-RPC."""

import argparse
import platform
import shutil
import time
from datetime import datetime, timezone
from functools import partial
from pathlib import Path
from xmlrpc.server import SimpleXMLRPCRequestHandler, SimpleXMLRPCServer

PUERTO_RPC = 5002
PRUEBA_ESTADO = "estado_agente"


class ManejadorRPC(SimpleXMLRPCRequestHandler):
    rpc_paths = ("/RPC2",)
    timeout = 5

    def do_POST(self):
        try:
            longitud = int(self.headers.get("Content-Length", ""))
        except ValueError:
            longitud = 0
        if not 0 < longitud <= 4096:
            self.send_error(400, "Longitud XML-RPC invalida")
            return
        if self.headers.get("Content-Encoding", "identity").lower() != "identity":
            self.send_error(415, "Codificacion no admitida")
            return
        super().do_POST()


def estado_agente(nodo_id, inicio):
    return {
        "nodo_id": nodo_id,
        "sistema": platform.system(),
        "segundos_activo": int(time.monotonic() - inicio),
        "disco_libre_gib": round(shutil.disk_usage(Path.cwd()).free / (1024 ** 3), 2),
        "fecha_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--puerto", type=int, default=PUERTO_RPC)
    parser.add_argument("--nodo", default="PC-LAB-01", help="Identificador registrado en el coordinador.")
    args = parser.parse_args()
    if not 0 <= args.puerto <= 65535:
        parser.error("--puerto debe estar entre 0 y 65535.")
    nodo_id = args.nodo.strip()
    if not nodo_id:
        parser.error("--nodo debe tener texto.")

    try:
        with SimpleXMLRPCServer(
            (args.host, args.puerto), requestHandler=ManejadorRPC, logRequests=False
        ) as servidor:
            servidor.register_function(partial(estado_agente, nodo_id, time.monotonic()), PRUEBA_ESTADO)
            host, puerto = servidor.server_address
            print(f"Agente XML-RPC de {nodo_id} escuchando en {host}:{puerto}", flush=True)
            servidor.serve_forever()
    except KeyboardInterrupt:
        print("\nAgente XML-RPC detenido.")
    except OSError as error:
        parser.exit(1, f"Error en el agente XML-RPC. {error}\n")


if __name__ == "__main__":
    main()
