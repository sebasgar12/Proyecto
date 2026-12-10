"""Portal del coordinador y API HTTP de incidencias."""

import json
import logging
import math
import re
import ssl
import threading
from collections import Counter, deque
from datetime import datetime, timezone
from http.client import HTTPException
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlsplit
from xml.parsers.expat import ExpatError
from xmlrpc.client import Error as ErrorRPC, ServerProxy, Transport

from agente_rpc import PRUEBA_ESTADO
from monitor_udp import INTERVALO_SEGUNDOS, consultar_nodo

ESTADOS_INCIDENCIA = {"abierta", "en_proceso", "resuelta"}
CAMPOS_EDITABLES = {"tipo", "descripcion", "estado"}
MAX_CUERPO_HTTP = 16 * 1024
ESPERA_RPC_SEGUNDOS = 3
LIMITE_LOGS_HTTP = 1000
RUTA_INCIDENCIAS = re.compile(r"/incidencias(?:/([^/]+))?/?")

PORTAL_HTML = """<!doctype html>
<html lang="es">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>Estado de los nodos</title>
  <style>
    :root {
      color-scheme: light;
      font-family: system-ui, sans-serif;
      color: #17304a;
      background: #f2f6fa;
    }
    * { box-sizing: border-box; }
    body { margin: 0; }
    main { max-width: 58rem; padding: 3rem 1.2rem; margin: auto; }
    h1 { margin: 0 0 .4rem; font-size: clamp(1.65rem, 4vw, 2.4rem); }
    p { line-height: 1.45; }
    #mensaje { color: #435870; margin: 0 0 1.5rem; min-height: 1.5em; }
    #mensaje[data-error="true"] { color: #a3252c; }
    .tabla { overflow-x: auto; background: #fff; border: 1px solid #ccd8e4; border-radius: .8rem; }
    table { border-collapse: collapse; width: 100%; min-width: 24rem; }
    th, td { text-align: left; padding: .95rem 1rem; }
    thead { background: #e7eff7; }
    tbody tr + tr { border-top: 1px solid #e0e8ef; }
    tbody th { font-weight: 650; overflow-wrap: anywhere; max-width: 24rem; }
    .estado { display: inline-block; white-space: nowrap; border-radius: 99rem; padding: .22rem .62rem; font-weight: 650; }
    .pendiente { color: #414d60; background: #edf0f4; }
    .en-linea { color: #12553d; background: #e0f4e9; }
    .sin-respuesta { color: #8b2530; background: #fae7e9; }
    @media (max-width: 34rem) {
      main { padding: 1.5rem .75rem; }
      table { min-width: 0; }
      th, td { padding: .7rem .5rem; font-size: .88rem; }
    }
  </style>
</head>
<body>
<main>
  <h1>Estado de los nodos</h1>
  <p id="mensaje" role="status">Conectando con el coordinador…</p>
  <div class="tabla">
    <table>
      <thead>
        <tr><th scope="col">Nodo</th><th scope="col">Estado</th><th scope="col">Última comprobación</th></tr>
      </thead>
      <tbody id="nodos"></tbody>
    </table>
  </div>
</main>
<script>
  const tabla = document.querySelector("#nodos");
  const mensaje = document.querySelector("#mensaje");
  const formatoFecha = new Intl.DateTimeFormat("es-MX", {
    dateStyle: "short", timeStyle: "medium"
  });
  const clasesEstado = {
    "En línea": "en-linea", "Sin respuesta": "sin-respuesta", "Pendiente": "pendiente"
  };

  function mostrarNodos(nodos) {
    const filas = nodos.map(({ nodo_id, estado, ultima_comprobacion }) => {
      const fila = document.createElement("tr");
      const nombre = document.createElement("th");
      nombre.scope = "row";
      nombre.textContent = nodo_id;
      fila.append(nombre);
      const indicador = document.createElement("span");
      indicador.className = "estado " + (clasesEstado[estado] ?? "pendiente");
      indicador.textContent = estado;
      fila.insertCell().append(indicador);
      fila.insertCell().textContent = ultima_comprobacion
        ? formatoFecha.format(new Date(ultima_comprobacion)) : "—";
      return fila;
    });
    tabla.replaceChildren(...filas);
  }

  async function actualizar() {
    try {
      const respuesta = await fetch("/api/nodos", { signal: AbortSignal.timeout(5000) });
      if (!respuesta.ok) throw new Error("Error al consultar el estado");
      mostrarNodos(await respuesta.json());
      mensaje.textContent = "Vista actualizada automáticamente.";
      mensaje.dataset.error = "false";
    } catch {
      mensaje.textContent = tabla.rows.length
        ? "Sin conexión con el coordinador. Se muestran los últimos datos recibidos."
        : "Sin conexión con el coordinador.";
      mensaje.dataset.error = "true";
    } finally {
      window.setTimeout(actualizar, 2000);
    }
  }

  actualizar();
</script>
</body>
</html>""".encode("utf-8")


class MonitorNodos:
    def __init__(self, nodos):
        self.nodos = nodos
        self.candado = threading.Lock()
        self.detener = threading.Event()
        self.estados = {
            nodo_id: {"nodo_id": nodo_id, "estado": "Pendiente", "ultima_comprobacion": None}
            for nodo_id, _, _ in nodos
        }

    def __enter__(self):
        for nodo in self.nodos:
            threading.Thread(target=self.vigilar, args=nodo, daemon=True).start()
        return self

    def __exit__(self, *exc):
        self.detener.set()

    def vigilar(self, nodo_id, host, puerto):
        while not self.detener.is_set():
            try:
                estado = consultar_nodo(nodo_id, host, puerto)
            except OSError as error:
                logging.warning("No se pudo consultar %s (%s:%s): %s", nodo_id, host, puerto, error)
                estado = {
                    "nodo_id": nodo_id,
                    "estado": "Sin respuesta",
                    "ultima_comprobacion": datetime.now(timezone.utc).isoformat(timespec="seconds"),
                }
            with self.candado:
                self.estados[nodo_id] = estado
            self.detener.wait(INTERVALO_SEGUNDOS)

    def instantanea(self):
        with self.candado:
            return [estado.copy() for estado in self.estados.values()]


class ErrorAPI(Exception):
    def __init__(self, codigo, mensaje, encabezados=()):
        super().__init__(mensaje)
        self.codigo = codigo
        self.encabezados = encabezados


class AuditoriaHTTP:
    def __init__(self):
        self.candado = threading.Lock()
        self.registros = deque(maxlen=LIMITE_LOGS_HTTP)
        self.total = 0
        self.por_metodo = Counter()
        self.por_familia = Counter({f"{numero}xx": 0 for numero in range(1, 6)})
        self.por_codigo = Counter()

    def registrar(self, metodo, ruta, codigo):
        familia = f"{codigo // 100}xx"
        with self.candado:
            self.total += 1
            self.por_metodo[metodo] += 1
            self.por_familia[familia] += 1
            self.por_codigo[str(codigo)] += 1
            self.registros.append({
                "numero": self.total,
                "fecha_utc": datetime.now(timezone.utc).isoformat(timespec="milliseconds"),
                "metodo": metodo,
                "ruta": ruta,
                "codigo": codigo,
                "familia": familia,
            })

    def consultar_logs(self):
        with self.candado:
            return {
                "total_solicitudes": self.total,
                "limite_registros": LIMITE_LOGS_HTTP,
                "registros": list(self.registros),
            }

    def consultar_contadores(self):
        with self.candado:
            return {
                "total_solicitudes": self.total,
                "por_metodo": dict(self.por_metodo),
                "por_familia": dict(self.por_familia),
                "por_codigo": dict(self.por_codigo),
            }


class TransporteDiagnostico(Transport):
    def make_connection(self, host):
        conexion = super().make_connection(host)
        conexion.timeout = ESPERA_RPC_SEGUNDOS
        return conexion


def validar_incidente(datos, metodo):
    if not isinstance(datos, dict) or not datos:
        raise ErrorAPI(400, "Envía un objeto JSON con los campos de la incidencia.")
    if datos.keys() - CAMPOS_EDITABLES:
        raise ErrorAPI(400, "Los campos editables son tipo, descripcion y estado.")

    obligatorios = {"tipo", "descripcion"} if metodo == "POST" else set()
    if metodo == "PUT":
        obligatorios = CAMPOS_EDITABLES
    faltantes = obligatorios - datos.keys()
    if faltantes:
        raise ErrorAPI(400, "Faltan campos: " + ", ".join(sorted(faltantes)) + ".")

    campos = {}
    for nombre, valor in datos.items():
        if not isinstance(valor, str) or not valor.strip():
            raise ErrorAPI(400, f"{nombre} debe ser texto no vacío.")
        try:
            valor.encode("utf-8")
        except UnicodeError as error:
            raise ErrorAPI(400, f"{nombre} debe contener texto UTF-8 válido.") from error
        campos[nombre] = valor.strip()
    if "estado" in campos and campos["estado"] not in ESTADOS_INCIDENCIA:
        raise ErrorAPI(400, "estado debe ser abierta, en_proceso o resuelta.")
    return campos


class ManejadorPortal(BaseHTTPRequestHandler):
    def log_message(self, formato, *argumentos):
        logging.info("Portal: " + formato, *argumentos)

    def log_request(self, code="-", size="-"):
        # También se llama cuando el servidor HTTP genera un error por su cuenta.
        if isinstance(code, int):
            metodo = self.command or "desconocido"
            ruta = getattr(self, "path", "").partition("?")[0] or "-"
            self.server.auditoria.registrar(metodo, ruta, code)
        super().log_request(code, size)

    def responder(self, codigo, tipo, cuerpo, encabezados=()):
        self.send_response(codigo)
        if cuerpo is not None:
            self.send_header("Content-Type", tipo)
            self.send_header("Content-Length", str(len(cuerpo)))
        for nombre, valor in encabezados:
            self.send_header(nombre, valor)
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        if cuerpo is not None:
            self.wfile.write(cuerpo)

    def responder_json(self, codigo, datos, encabezados=()):
        cuerpo = None if datos is None else json.dumps(datos, ensure_ascii=False).encode("utf-8")
        self.responder(codigo, "application/json; charset=utf-8", cuerpo, encabezados)

    def leer_json(self):
        if self.headers.get("Transfer-Encoding") is not None:
            raise ErrorAPI(400, "Envía el cuerpo con Content-Length.")
        longitudes = self.headers.get_all("Content-Length", [])
        if len(longitudes) != 1 or not re.fullmatch(r"[0-9]+", longitudes[0]):
            raise ErrorAPI(400, "Content-Length inválido.")
        try:
            longitud = int(longitudes[0])
        except ValueError as error:
            raise ErrorAPI(400, "Content-Length inválido.") from error
        if longitud > MAX_CUERPO_HTTP:
            raise ErrorAPI(413, "El cuerpo supera el máximo de 16 KiB.")
        if self.headers.get_content_type() != "application/json":
            raise ErrorAPI(415, "Usa Content-Type: application/json.")
        try:
            cuerpo = self.rfile.read(longitud)
        except TimeoutError as error:
            raise ErrorAPI(408, "El cuerpo no llegó a tiempo.") from error
        if len(cuerpo) != longitud:
            raise ErrorAPI(400, "El cuerpo llegó incompleto.")
        try:
            return json.loads(cuerpo.decode("utf-8"))
        except (ValueError, RecursionError) as error:
            raise ErrorAPI(400, "El cuerpo debe ser JSON UTF-8 válido.") from error

    def listar_filtrado(self, consulta):
        try:
            parametros = parse_qs(consulta, keep_blank_values=True, errors="strict", max_num_fields=2)
        except ValueError as error:
            raise ErrorAPI(400, "Filtros inválidos.") from error
        if parametros.keys() - {"tipo", "estado"} or any(
            len(valores) != 1 or not valores[0].strip()
            for valores in parametros.values()
        ):
            raise ErrorAPI(400, "Usa solo los filtros tipo y estado, una vez cada uno.")
        filtros = {campo: valores[0].strip() for campo, valores in parametros.items()}
        if "estado" in filtros and filtros["estado"] not in ESTADOS_INCIDENCIA:
            raise ErrorAPI(400, "estado debe ser abierta, en_proceso o resuelta.")
        return self.server.almacen.listar(filtros)

    def procesar_incidencias(self, identificador, consulta):
        almacen = self.server.almacen
        if identificador is None:
            if self.command == "GET":
                return 200, self.listar_filtrado(consulta), ()
            if self.command == "POST":
                datos = validar_incidente(self.leer_json(), self.command)
                incidencia = almacen.crear(datos)
                encabezados = (("Location", f"/incidencias/{incidencia['folio']}"),)
                return 201, incidencia, encabezados
            raise ErrorAPI(405, "Método no permitido.", (("Allow", "GET, POST"),))

        if self.command not in {"GET", "PATCH", "PUT", "DELETE"}:
            raise ErrorAPI(405, "Método no permitido.", (("Allow", "GET, PATCH, PUT, DELETE"),))
        try:
            if not re.fullmatch(r"[0-9]+", identificador):
                raise ValueError
            folio = int(identificador)
            if folio < 1:
                raise ValueError
        except ValueError as error:
            raise ErrorAPI(400, "El folio debe ser un entero positivo.") from error

        if self.command == "DELETE":
            if almacen.eliminar(folio):
                return 204, None, ()
            raise ErrorAPI(404, "Incidencia no encontrada.")
        if self.command == "GET":
            incidencia = almacen.obtener(folio)
        else:
            campos = validar_incidente(self.leer_json(), self.command)
            incidencia = almacen.actualizar(folio, campos)
        if incidencia is None:
            raise ErrorAPI(404, "Incidencia no encontrada.")
        return 200, incidencia, ()

    def procesar_diagnostico(self):
        if self.command != "POST":
            raise ErrorAPI(405, "Método no permitido.", (("Allow", "POST"),))
        datos = self.leer_json()
        if not isinstance(datos, dict) or datos.keys() != {"nodo_id", "prueba"}:
            raise ErrorAPI(400, "Envía solo nodo_id y prueba.")
        nodo_id = datos["nodo_id"]
        if not isinstance(nodo_id, str) or not nodo_id.strip():
            raise ErrorAPI(400, "nodo_id debe ser texto no vacío.")
        nodo_id = nodo_id.strip()
        if datos["prueba"] != PRUEBA_ESTADO:
            raise ErrorAPI(400, f"La prueba disponible es {PRUEBA_ESTADO}.")
        destino = self.server.destinos_rpc.get(nodo_id)
        if destino is None:
            raise ErrorAPI(404, "Nodo no registrado.")

        host, puerto = destino
        try:
            with ServerProxy(
                f"http://{host}:{puerto}/RPC2", transport=TransporteDiagnostico()
            ) as agente:
                resultado = agente.estado_agente()
        except TimeoutError as error:
            raise ErrorAPI(504, "El agente XML-RPC no respondió a tiempo.") from error
        except (OSError, HTTPException, ErrorRPC, ExpatError, ValueError) as error:
            logging.warning("Diagnóstico XML-RPC fallido para %s: %s", nodo_id, error)
            raise ErrorAPI(502, "El agente XML-RPC no está disponible o devolvió un error.") from error
        if not isinstance(resultado, dict) or resultado.get("nodo_id") != nodo_id:
            raise ErrorAPI(502, "El agente XML-RPC devolvió una identidad inesperada.")
        sistema = resultado.get("sistema")
        fecha = resultado.get("fecha_utc")
        segundos = resultado.get("segundos_activo")
        espacio = resultado.get("disco_libre_gib")
        if (
            not isinstance(sistema, str) or not isinstance(fecha, str)
            or type(segundos) is not int or segundos < 0
            or type(espacio) is not float or not math.isfinite(espacio) or espacio < 0
        ):
            raise ErrorAPI(502, "El agente XML-RPC devolvió un diagnóstico inválido.")
        reporte = {
            "nodo_id": nodo_id,
            "sistema": sistema,
            "segundos_activo": segundos,
            "disco_libre_gib": espacio,
            "fecha_utc": fecha,
        }
        return 200, {"nodo_id": nodo_id, "prueba": PRUEBA_ESTADO, "resultado": reporte}, ()

    def atender(self):
        try:
            url = urlsplit(self.path)
        except ValueError:
            self.responder_json(400, {"error": "Ruta inválida."})
            return
        if url.path in {"/", "/api/nodos", "/logs", "/contadores"}:
            if self.command != "GET":
                self.responder_json(405, {"error": "Método no permitido."}, (("Allow", "GET"),))
            elif url.path == "/":
                self.responder(200, "text/html; charset=utf-8", PORTAL_HTML)
            elif url.path == "/logs":
                self.responder_json(200, self.server.auditoria.consultar_logs())
            elif url.path == "/contadores":
                self.responder_json(200, self.server.auditoria.consultar_contadores())
            else:
                self.responder_json(200, self.server.monitor.instantanea())
            return

        ruta = RUTA_INCIDENCIAS.fullmatch(url.path)
        if ruta is None and url.path != "/diagnostico":
            self.responder_json(404, {"error": "Ruta no encontrada."})
            return
        try:
            if url.path == "/diagnostico":
                codigo, datos, encabezados = self.procesar_diagnostico()
            else:
                codigo, datos, encabezados = self.procesar_incidencias(ruta.group(1), url.query)
        except ErrorAPI as error:
            self.responder_json(error.codigo, {"error": str(error)}, error.encabezados)
        except OSError:
            logging.exception("No se pudo procesar la solicitud")
            self.responder_json(500, {"error": "No se pudo completar la operación."})
        else:
            self.responder_json(codigo, datos, encabezados)

    do_GET = do_POST = do_PATCH = do_PUT = do_DELETE = atender


class ServidorPortal(ThreadingHTTPServer):
    daemon_threads = True

    def __init__(self, direccion, monitor, almacen, certificado=None, llave=None, *, destinos_rpc=None):
        contexto = None
        if certificado is not None:
            contexto = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
            contexto.load_cert_chain(certificado, llave)
        self.monitor = monitor
        self.almacen = almacen
        self.destinos_rpc = destinos_rpc or {}
        self.auditoria = AuditoriaHTTP()
        super().__init__(direccion, ManejadorPortal)
        if contexto is not None:
            try:
                self.socket = contexto.wrap_socket(
                    self.socket, server_side=True, do_handshake_on_connect=False
                )
            except BaseException:
                self.server_close()
                raise

    def get_request(self):
        conexion, direccion = super().get_request()
        conexion.settimeout(10)
        return conexion, direccion
