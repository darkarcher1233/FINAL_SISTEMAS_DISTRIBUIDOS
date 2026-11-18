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
        pass

    def _id_de_ruta(self):
        """De '/ws/WS1' saca 'WS1'; si la ruta no es /ws/<id>, None."""
        pass

    def do_POST(self):
        """/ws: lee JSON del cuerpo, valida id/ubicacion/password y llama a registrar_ws."""
        pass

    def do_GET(self):
        """/ws/<id>: get_ws y devuelve id, ubicacion, estado (sin password_hash)."""
        pass

    def do_DELETE(self):
        """/ws/<id>: baja_ws."""
        pass


def main():
    """crear_tablas, ThreadingHTTPServer + ssl.SSLContext con CERT/KEY, serve_forever."""
    pass


if __name__ == "__main__":
    main()
