"""Recibe alertas TCP y publica en un portal los estados comprobados por UDP."""

import argparse
import json
import logging
import os
import socketserver
import tempfile
import threading
from datetime import datetime, timezone
from pathlib import Path

from agente_rpc import PUERTO_RPC
from monitor_udp import PUERTO_UDP
from portal_nodos import MonitorNodos, ServidorPortal

PUERTO_TCP = 5000
MAX_LINEA = 4096  # Incluye el salto de línea LF.
ESPERA_SEGUNDOS = 10
CAMPOS_ALERTA = ("nodo_id", "tipo", "descripcion")


def validar_alerta(linea):
    datos = json.loads(linea.decode("utf-8"))
    if not isinstance(datos, dict):
        raise ValueError("La alerta debe ser un objeto JSON")

    alerta = {}
    for campo in CAMPOS_ALERTA:
        valor = datos.get(campo)
        if not isinstance(valor, str) or not valor.strip():
            raise ValueError(f"{campo} debe ser texto no vacío")
        # JSON admite escapes que pueden representar un sustituto Unicode aislado.
        valor.encode("utf-8")
        alerta[campo] = valor.strip()
    return alerta


class AlmacenIncidencias:
    def __init__(self, ruta):
        self.ruta = ruta
        self.candado = threading.Lock()
        try:
            self.estado = json.loads(ruta.read_text(encoding="utf-8"))
        except FileNotFoundError:
            self.estado = {"siguiente_folio": 1, "incidencias": []}
        self.comprobar_estado()

    def comprobar_estado(self):
        if not isinstance(self.estado, dict):
            raise ValueError("Formato inválido en incidencias.json")

        incidencias = self.estado.get("incidencias")
        siguiente = self.estado.get("siguiente_folio")
        if not isinstance(incidencias, list) or type(siguiente) is not int:
            raise ValueError("Formato inválido en incidencias.json")

        folios = set()
        for incidencia in incidencias:
            folio = incidencia.get("folio") if isinstance(incidencia, dict) else None
            if type(folio) is not int or not 1 <= folio < siguiente or folio in folios:
                raise ValueError("Folios inválidos en incidencias.json")
            folios.add(folio)
        if siguiente < 1:
            raise ValueError("Siguiente folio inválido en incidencias.json")

    def guardar(self, alerta):
        return self.crear(alerta)["folio"]

    def crear(self, datos):
        # TCP y HTTP reservan folios y escriben con el mismo candado.
        with self.candado:
            folio = self.estado["siguiente_folio"]
            incidencia = {
                "nodo_id": None,
                "estado": "abierta",
                **datos,
                "folio": folio,
                "fecha_registro": datetime.now(timezone.utc).isoformat(timespec="seconds"),
            }
            self.confirmar([*self.estado["incidencias"], incidencia], folio + 1)
            return incidencia.copy()

    def listar(self, filtros):
        with self.candado:
            return [
                incidencia.copy()
                for incidencia in self.estado["incidencias"]
                if all(incidencia.get(campo) == valor for campo, valor in filtros.items())
            ]

    def buscar_indice(self, folio):
        # Se llama con el candado adquirido para que el índice siga siendo válido.
        return next(
            (indice for indice, incidencia in enumerate(self.estado["incidencias"])
             if incidencia["folio"] == folio),
            None,
        )

    def obtener(self, folio):
        with self.candado:
            indice = self.buscar_indice(folio)
            if indice is None:
                return None
            return self.estado["incidencias"][indice].copy()

    def actualizar(self, folio, cambios):
        with self.candado:
            indice = self.buscar_indice(folio)
            if indice is None:
                return None
            incidencias = self.estado["incidencias"].copy()
            incidencias[indice] = {**incidencias[indice], **cambios}
            self.confirmar(incidencias, self.estado["siguiente_folio"])
            return incidencias[indice].copy()

    def eliminar(self, folio):
        with self.candado:
            indice = self.buscar_indice(folio)
            if indice is None:
                return False
            incidencias = self.estado["incidencias"].copy()
            del incidencias[indice]
            self.confirmar(incidencias, self.estado["siguiente_folio"])
            return True

    def confirmar(self, incidencias, siguiente_folio):
        nuevo_estado = {
            **self.estado,
            "incidencias": incidencias,
            "siguiente_folio": siguiente_folio,
        }
        self.escribir(nuevo_estado)
        self.estado = nuevo_estado

    def escribir(self, estado):
        # Se reemplaza el archivo solo después de escribir el JSON completo.
        archivo = tempfile.NamedTemporaryFile(
            mode="w", encoding="utf-8", dir=self.ruta.parent, delete=False
        )
        temporal = Path(archivo.name)
        try:
            with archivo:
                json.dump(estado, archivo, ensure_ascii=False, indent=2)
                archivo.write("\n")
                archivo.flush()
                os.fsync(archivo.fileno())
            temporal.replace(self.ruta)
        finally:
            temporal.unlink(missing_ok=True)


class ReceptorAlertas(socketserver.StreamRequestHandler):
    timeout = ESPERA_SEGUNDOS

    def responder(self, datos):
        cuerpo = (json.dumps(datos, ensure_ascii=False) + "\n").encode("utf-8")
        self.wfile.write(cuerpo)

    def handle(self):
        try:
            self.recibir_alertas()
        except TimeoutError:
            logging.warning("Tiempo de espera agotado para %s", self.client_address)
        except OSError as error:
            logging.warning("Error de conexión con %s: %s", self.client_address, error)

    def recibir_alertas(self):
        while True:
            # readline reúne fragmentos TCP y separa líneas, sin decodificar a medias.
            linea = self.rfile.readline(MAX_LINEA + 1)
            if not linea:
                return
            if len(linea) > MAX_LINEA or not linea.endswith(b"\n"):
                logging.warning("Trama incompleta o demasiado larga de %s", self.client_address)
                self.responder({"error": "trama_invalida"})
                return

            try:
                alerta = validar_alerta(linea)
            except (ValueError, RecursionError) as error:
                logging.warning("Alerta inválida de %s: %s", self.client_address, error)
                self.responder({"error": "alerta_invalida"})
                continue

            try:
                folio = self.server.almacen.guardar(alerta)
            except OSError:
                logging.exception("No se pudo guardar una alerta de %s", self.client_address)
                self.responder({"error": "error_persistencia"})
                continue

            self.responder({"folio": folio})


class CoordinadorTCP(socketserver.ThreadingTCPServer):
    allow_reuse_address = True
    daemon_threads = True

    def __init__(self, direccion, almacen):
        self.almacen = almacen
        super().__init__(direccion, ReceptorAlertas)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--puerto", type=int, default=PUERTO_TCP)
    parser.add_argument("--datos", type=Path, default=Path("."))
    parser.add_argument("--host-web", default="127.0.0.1", help="Dirección de escucha del portal.")
    parser.add_argument("--puerto-web", type=int, help="Puerto del portal. 8080 para HTTP o 8443 para HTTPS.")
    parser.add_argument("--certificado", type=Path, help="Certificado PEM del portal.")
    parser.add_argument("--llave", type=Path, help="Llave privada PEM del portal.")
    parser.add_argument(
        "--nodo", action="append", nargs=3, metavar=("ID", "HOST", "PUERTO"),
        help="Nodo UDP registrado. Se puede repetir para agregar más nodos.",
    )
    parser.add_argument(
        "--rpc-nodo", action="append", nargs=2, metavar=("ID", "PUERTO"), default=[],
        help="Puerto XML-RPC alternativo de un nodo registrado.",
    )
    args = parser.parse_args()

    if (args.certificado is None) != (args.llave is None):
        parser.error("Indica --certificado y --llave juntos.")
    esquema = "https" if args.certificado else "http"
    puerto_web = args.puerto_web
    if puerto_web is None:
        puerto_web = 8443 if esquema == "https" else 8080
    if not 0 <= puerto_web <= 65535:
        parser.error("--puerto-web debe estar entre 0 y 65535.")

    nodos = []
    ids = set()
    configuracion = args.nodo or [("PC-LAB-01", "127.0.0.1", str(PUERTO_UDP))]
    for nodo_id, host, puerto in configuracion:
        nodo_id = nodo_id.strip()
        try:
            puerto = int(puerto)
        except ValueError:
            parser.error(f"El puerto del nodo {nodo_id} debe ser un número.")
        if not 1 <= puerto <= 65535:
            parser.error(f"El puerto del nodo {nodo_id} debe estar entre 1 y 65535.")
        if not nodo_id or nodo_id in ids:
            parser.error(f"Identificador de nodo vacío o repetido: {nodo_id!r}.")
        ids.add(nodo_id)
        nodos.append((nodo_id, host, puerto))
    monitor = MonitorNodos(nodos)
    puertos_rpc = {}
    for nodo_id, puerto in args.rpc_nodo:
        nodo_id = nodo_id.strip()
        if nodo_id not in ids or nodo_id in puertos_rpc:
            parser.error(f"El nodo XML-RPC debe estar registrado y aparecer una sola vez: {nodo_id!r}.")
        try:
            puerto = int(puerto)
        except ValueError:
            parser.error(f"El puerto XML-RPC del nodo {nodo_id} debe ser un número.")
        if not 1 <= puerto <= 65535:
            parser.error(f"El puerto XML-RPC del nodo {nodo_id} debe estar entre 1 y 65535.")
        puertos_rpc[nodo_id] = puerto
    destinos_rpc = {
        nodo_id: (host, puertos_rpc.get(nodo_id, PUERTO_RPC))
        for nodo_id, host, _ in nodos
    }

    try:
        args.datos.mkdir(exist_ok=True, parents=True)
        logging.basicConfig(
            filename=args.datos / "errores_red.log",
            encoding="utf-8",
            level=logging.WARNING,
            format="%(asctime)s %(levelname)s %(message)s",
        )
        almacen = AlmacenIncidencias(args.datos / "incidencias.json")
        with (
            CoordinadorTCP((args.host, args.puerto), almacen) as servidor,
            ServidorPortal(
                (args.host_web, puerto_web), monitor, almacen, args.certificado, args.llave,
                destinos_rpc=destinos_rpc,
            ) as portal,
            monitor,
        ):
            hilo_portal = threading.Thread(target=portal.serve_forever, daemon=True)
            hilo_portal.start()
            try:
                host, puerto = servidor.server_address
                print(f"Coordinador TCP escuchando en {host}:{puerto}", flush=True)
                host_web, puerto_web = portal.server_address
                print(f"Portal de nodos en {esquema}://{host_web}:{puerto_web}/", flush=True)
                servidor.serve_forever()
            finally:
                portal.shutdown()
                hilo_portal.join()
    except KeyboardInterrupt:
        print("\nCoordinador detenido.")
    except (OSError, ValueError) as error:
        parser.exit(1, f"No se pudo iniciar el coordinador: {error}\n")


if __name__ == "__main__":
    main()
