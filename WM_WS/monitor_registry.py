"""
monitor_registry.py: parte del MONITOR que habla con WM_Registry (API REST por HTTPS)
Responsable: Vlad · Release 2
Lo usa: WM_WS/WM_WS_M.py (opciones del menú)

QUÉ TIENE
  - registrarse(ws_id, ubicacion)           -> POST /ws; Registry devuelve el password y se
                                               guarda en credenciales_<WS>.json
  - darse_de_baja(ws_id)                    -> DELETE /ws/<id> y borra credenciales_<WS>.json
  - leer_password(ws_id)                    -> password guardado o None (lo usa monitor_central.py)
  Si algo va mal lanzan ErrorRegistry con el motivo.

SEGURIDAD
  El certificado del Registry es autofirmado: solo se confía en WM_Registry/cert.pem.
  También se comprueba que el certificado sea del host al que se conecta.

La dirección del Registry sale de REGISTRY=<ip:puerto> (variable de entorno o .env).
"""

import http.client
import json
import os
import ssl

RAIZ = os.environ.get("WM_CONFIG_DIR") or os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
CERT = os.path.join(RAIZ, "WM_Registry", "cert.pem")
RUTA_ENV = os.path.join(RAIZ, ".env")
# Carpeta de credenciales_<WS>.json. En Docker es un volumen: así sobreviven a recrear el contenedor
DIR_CREDENCIALES = os.environ.get("WM_CREDENCIALES_DIR") or RAIZ
TIMEOUT = 5   # segundos de espera máxima


class ErrorRegistry(Exception):
    """No se ha podido hacer la operación en Registry."""


def ruta_credenciales(ws_id):
    return os.path.join(DIR_CREDENCIALES, "credenciales_" + ws_id + ".json")


def leer_password(ws_id):
    """Devuelve el password guardado de la WS o None si no está registrada."""
    try:
        with open(ruta_credenciales(ws_id), encoding="utf-8") as fichero:
            datos = json.load(fichero)
        return datos["password"]
    except (OSError, ValueError, KeyError):
        return None


def _leer_variable(nombre):
    """Busca la variable en el entorno y, si no está, en el fichero .env."""
    valor = os.environ.get(nombre, "").strip()
    if valor:
        return valor
    if os.path.isfile(RUTA_ENV):
        with open(RUTA_ENV, encoding="utf-8-sig") as fichero:
            for linea in fichero:
                clave, _, valor = linea.partition("=")
                if clave.strip() == nombre:
                    return valor.strip()
    return ""


def _direccion_registry():
    """Devuelve (host, puerto) del Registry."""
    direccion = _leer_variable("REGISTRY")
    host, _, puerto = direccion.rpartition(":")
    if not host or not puerto.isdigit():
        raise ErrorRegistry("Falta REGISTRY=<ip:puerto> en el .env o está mal escrita")
    return host, int(puerto)


def _peticion(metodo, ruta, datos=None, ws_id=None):
    """Hace la petición HTTPS. Devuelve (código HTTP, dict de la respuesta).
    ws_id: si hay credenciales guardadas, se manda su password (Registry lo pide para todo menos
    el primer alta)."""
    host, puerto = _direccion_registry()
    if not os.path.isfile(CERT):
        raise ErrorRegistry("Falta el certificado del Registry: " + CERT)

    cuerpo = None
    cabeceras = {}
    password = leer_password(ws_id) if ws_id else None
    if password:
        cabeceras["Authorization"] = "Bearer " + password
    if datos is not None:
        cuerpo = json.dumps(datos).encode("utf-8")
        cabeceras["Content-Type"] = "application/json"

    conexion = None
    try:
        # create_default_context activa la verificación del certificado y del host
        contexto = ssl.create_default_context(cafile=CERT)
        conexion = http.client.HTTPSConnection(host, puerto, timeout=TIMEOUT, context=contexto)
        conexion.request(metodo, ruta, cuerpo, cabeceras)
        respuesta = conexion.getresponse()
        contenido = json.loads(respuesta.read())
        return respuesta.status, contenido
    except ssl.SSLCertVerificationError as error:
        raise ErrorRegistry("Certificado del Registry no válido: " + error.verify_message)
    except (OSError, http.client.HTTPException, ValueError) as error:
        raise ErrorRegistry(f"Sin respuesta válida del Registry ({host}:{puerto}): {error}")
    finally:
        if conexion is not None:
            conexion.close()


def registrarse(ws_id, ubicacion):
    """Da de alta la WS en Registry y guarda las credenciales que devuelve."""
    datos = {"id": ws_id, "ubicacion": ubicacion}
    codigo, respuesta = _peticion("POST", "/ws", datos, ws_id)
    if codigo != 201:
        raise ErrorRegistry(f"Registry respondió {codigo}: {respuesta.get('error', '')}")
    password = respuesta.get("password")
    if not isinstance(password, str) or not password:
        raise ErrorRegistry("Registry no ha devuelto las credenciales")

    try:
        with open(ruta_credenciales(ws_id), "w", encoding="utf-8") as fichero:
            json.dump({"id": ws_id, "password": password}, fichero)
    except OSError as error:
        raise ErrorRegistry(f"{ws_id} registrada, pero no se guardaron las credenciales: {error}")


def darse_de_baja(ws_id):
    """Da de baja la WS en Registry y borra sus credenciales."""
    codigo, respuesta = _peticion("DELETE", "/ws/" + ws_id, ws_id=ws_id)
    if codigo != 200:
        raise ErrorRegistry(f"Registry respondió {codigo}: {respuesta.get('error', '')}")

    try:
        if os.path.exists(ruta_credenciales(ws_id)):
            os.remove(ruta_credenciales(ws_id))
    except OSError as error:
        raise ErrorRegistry(f"{ws_id} dada de baja, pero no se borraron las credenciales: {error}")


if __name__ == "__main__":
    # Para los scripts del laboratorio (pc_vlad.ps1), dentro del contenedor del Monitor:
    #   python -m WM_WS.monitor_registry WS1 "Parque Norte" [--forzar]
    # Registra la WS solo si aún no tiene credenciales (--forzar: aunque las tenga).
    # El Monitor en marcha las lee en su siguiente intento y entra solo en Central.
    import sys

    argumentos = [a for a in sys.argv[1:] if a != "--forzar"]
    if len(argumentos) != 2:
        print('USO: python -m WM_WS.monitor_registry <id_ws> <ubicacion> [--forzar]')
        sys.exit(2)
    ws, lugar = argumentos
    if leer_password(ws) and "--forzar" not in sys.argv:
        print(f"{ws} ya estaba registrada")
        sys.exit(0)
    try:
        registrarse(ws, lugar)
    except ErrorRegistry as error:
        print(f"{ws}: imposible registrarse: {error}")
        sys.exit(1)
    print(f"{ws} registrada en Registry")
