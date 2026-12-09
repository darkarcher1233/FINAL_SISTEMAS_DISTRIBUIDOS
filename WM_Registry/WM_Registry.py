"""EC_Registry: API REST (HTTPS) para dar de alta / baja las WS.

Uso (desde la raíz del repo):
    python -m WM_Registry.WM_Registry [puerto]      # por defecto 8443

Endpoints:
    POST   /ws         {"id": "WS1", "ubicacion": "Alicante", "password": "..."}  -> 201 | 400
    GET    /ws/<id>    -> 200 {"id", "ubicacion", "estado"} | 404
    DELETE /ws/<id>    -> 200 | 404
"""

import json
import os
import ssl
import sys
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from WM_Central.db import baja_ws, crear_tablas, get_ws, registrar_ws

DIR = os.path.dirname(os.path.abspath(__file__))
CERT = os.path.join(DIR, "cert.pem")
KEY = os.path.join(DIR, "key.pem")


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

    def _id_de_ruta(self):
        """De '/ws/WS1' saca 'WS1'; si la ruta no es /ws/<id>, None."""
        partes = self.path.split("/")
        if len(partes) == 3 and partes[1] == "ws" and partes[2]:
            return partes[2]
        return None

    def do_POST(self):
        """/ws: lee JSON del cuerpo, valida id/ubicacion/password y llama a registrar_ws."""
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

        for campo in ("id", "ubicacion", "password"):
            valor = datos.get(campo)
            if not isinstance(valor, str) or not valor:
                self._responder(400, {"error": f"Falta {campo} o no es texto"})
                return

        registrar_ws(datos["id"], datos["ubicacion"], datos["password"])
        self._responder(201, {"id": datos["id"], "ubicacion": datos["ubicacion"]})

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

        self._responder(200, {"id": ws["id"], "ubicacion": ws["ubicacion"], "estado": ws["estado"]})

    def do_DELETE(self):
        """/ws/<id>: baja_ws."""
        id_ws = self._id_de_ruta()
        if id_ws is None:
            self._responder(404, {"error": "Ruta no encontrada"})
            return

        if not baja_ws(id_ws):
            self._responder(404, {"error": "WS no registrada"})
            return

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
