"""WM_Registry: API REST (HTTPS) para dar de alta / baja las WS.

Uso (desde la raíz del repo):
    python -m WM_Registry.WM_Registry [puerto]      # por defecto 8443

Endpoints:
    POST   /ws         {"id": "WS1", "ubicacion": "Alicante"}
                       -> 201 {"id", "ubicacion", "password", "caduca"} | 400 | 401
                       El password lo genera Registry: son las credenciales que la WS usará
                       para autenticarse en WM_Central (el enunciado pide que las devuelva Registry).
                       Caduca a los TOKEN_CADUCIDAD_MIN minutos (por defecto 1440 = 24 h).
    GET    /ws/<id>    -> 200 {"id", "ubicacion", "estado"} | 401 | 404
    DELETE /ws/<id>    -> 200 | 401 | 404

AUTENTICACIÓN: el alta de una WS nueva es libre. Todo lo demás (consultar, dar de baja o volver a
dar de alta una WS que ya tiene password) exige la cabecera  Authorization: Bearer <password de
esa WS>  o  Authorization: Bearer <CENTRAL_ADMIN_TOKEN>  (administrador).
"""

import json
import os
import secrets
import ssl
import sys
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from WM_Central.db import baja_ws, comprobar_password, crear_tablas, get_ws, registrar_ws
from common.admin import autorizado
from common.audit import audit

DIR = os.path.dirname(os.path.abspath(__file__))
CERT = os.path.join(DIR, "cert.pem")
KEY = os.path.join(DIR, "key.pem")
CADUCIDAD_MIN = float(os.environ.get("TOKEN_CADUCIDAD_MIN") or 1440)   # vida del password


class Handler(BaseHTTPRequestHandler):
    def _responder(self, codigo, datos=None):
        """Envía respuesta JSON con código HTTP."""
        if datos is None:
            datos = {}
        cuerpo = json.dumps(datos, ensure_ascii=False).encode("utf-8")
        self.send_response(codigo)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(cuerpo)))
        self.end_headers()
        self.wfile.write(cuerpo)

    def _autenticado(self, ws):
        """True si el cliente manda el password de esa WS o el token de administrador."""
        cabecera = self.headers.get("Authorization") or ""
        if autorizado(cabecera):
            return True
        if not cabecera.startswith("Bearer ") or not ws["password_hash"]:
            return False
        return comprobar_password(cabecera[len("Bearer "):], ws["password_hash"])

    def _denegar(self, id_ws):
        audit("AUTH_KO", id_ws, self.client_address[0], {"motivo": "REGISTRY_SIN_AUTORIZACION"})
        self._responder(401, {"error": "Falta Authorization: Bearer <password de la WS>"})

    def _id_de_ruta(self):
        """De '/ws/WS1' saca 'WS1'; si la ruta no es /ws/<id>, None."""
        partes = self.path.split("/")
        if len(partes) == 3 and partes[1] == "ws" and partes[2]:
            return partes[2]
        return None

    def do_POST(self):
        """/ws: lee JSON del cuerpo, valida id/ubicacion, genera el password y lo devuelve."""
        if self.path != "/ws":
            self._responder(404, {"error": "Ruta no encontrada"})
            return

        try:
            largo = int(self.headers.get("Content-Length") or 0)
            datos = json.loads(self.rfile.read(largo))
        except ValueError:
            self._responder(400, {"error": "JSON no válido"})
            return

        if not isinstance(datos, dict):
            self._responder(400, {"error": "El cuerpo debe ser un objeto JSON"})
            return

        for campo in ("id", "ubicacion"):
            valor = datos.get(campo)
            if not isinstance(valor, str) or not valor:
                self._responder(400, {"error": f"Falta {campo} o no es texto"})
                return

        existente = get_ws(datos["id"])
        if existente and existente["password_hash"] and not self._autenticado(existente):
            self._denegar(datos["id"])   # nadie puede cambiar el password de otra WS
            return

        # Password aleatorio y seguro. token_urlsafe solo usa letras, números, '-' y '_':
        # nunca lleva '#', que separa los campos de REG en el socket con Central
        password = secrets.token_urlsafe(16)
        caduca = time.time() + CADUCIDAD_MIN * 60
        registrar_ws(datos["id"], datos["ubicacion"], password, caduca)
        audit("REGISTRO", datos["id"], self.client_address[0], {"ubicacion": datos["ubicacion"]})
        self._responder(201, {"id": datos["id"], "ubicacion": datos["ubicacion"], "password": password,
                              "caduca": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(caduca))})

    def do_GET(self):
        """/ws/<id>: get_ws y devuelve id, ubicacion, estado (sin password_hash)."""
        id_ws = self._id_de_ruta()
        if id_ws is None:
            self._responder(404, {"error": "Ruta no encontrada"})
            return

        ws = get_ws(id_ws)
        if ws is None:
            self._responder(404, {"error": "WS no registrada"})
            return
        if not self._autenticado(ws):
            self._denegar(id_ws)
            return

        self._responder(200, {"id": ws["id"], "ubicacion": ws["ubicacion"], "estado": ws["estado"]})

    def do_DELETE(self):
        """/ws/<id>: baja_ws."""
        id_ws = self._id_de_ruta()
        if id_ws is None:
            self._responder(404, {"error": "Ruta no encontrada"})
            return

        ws = get_ws(id_ws)
        if ws is None:
            self._responder(404, {"error": "WS no registrada"})
            return
        if not self._autenticado(ws):
            self._denegar(id_ws)
            return
        baja_ws(id_ws)

        audit("BAJA", id_ws, self.client_address[0])
        self._responder(200, {"id": id_ws})


def main():
    """crear_tablas, ThreadingHTTPServer + ssl.SSLContext con CERT/KEY, serve_forever."""
    puerto = int(sys.argv[1]) if len(sys.argv) > 1 else 8443
    crear_tablas()

    contexto = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    contexto.load_cert_chain(CERT, KEY)

    servidor = ThreadingHTTPServer(("0.0.0.0", puerto), Handler)
    servidor.socket = contexto.wrap_socket(
        servidor.socket, server_side=True, do_handshake_on_connect=False
    )

    print(f"Registry escuchando en https://localhost:{puerto}", flush=True)
    try:
        servidor.serve_forever()
    except KeyboardInterrupt:
        print("Cerrando Registry.")
    finally:
        servidor.server_close()


if __name__ == "__main__":
    main()
