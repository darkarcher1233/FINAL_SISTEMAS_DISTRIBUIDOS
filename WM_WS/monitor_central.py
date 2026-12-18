"""
monitor_central.py: mitad del MONITOR que habla con CENTRAL (sockets)
Responsable: Abde · Semana 1 · Tarjeta Trello: "WM_WS_M, parte Central"
Lo usan: WM_WS/WM_WS_M.py (programa principal) y WM_WS/monitor_engine.py (de Vlad)

QUÉ TIENE
  - registrar(ip_central, puerto_central, ws_id, ubicacion) -> bool
        Conecta con WM_Central, envía  REG#<ws_id>#<ubicacion>#<password>  y espera  OK#<clave>.
        Deja el socket ABIERTO: si se cierra, Central marca la WS como DESCONECTADA.
  - mantener_conexion(...)  -> hilo: registra y, si se pierde la conexión con Central
        (Central parada, red caída), vuelve a registrarse cada REINTENTO segundos.
  - Con CENTRAL_TLS=1 el socket va dentro de TLS (certificado WM_Registry/cert.pem)
  - _latido()             -> envía  VIVO#<ws_id>  cada 2 s (mensaje de vida)
  - notificar_fuga()      -> envía  FUGA#<ws_id>
  - notificar_resuelta()  -> envía  RESUELTA#<ws_id>
  - al_registrar: función opcional que se llama tras cada registro correcto
        (WM_WS_M la usa para volver a avisar de una FUGA que siga activa)
  - estado: dict para la pantalla web del Monitor

CONTRATO CON VLAD: monitor_engine.py importa notificar_fuga() y notificar_resuelta()
y las llama cuando el Engine pasa a KO o vuelve a OK. Si cambias sus nombres, avisa.

Usa common/sockets_utils.py (enviar / recibir). Mensajes: docs/PROTOCOLO.md
"""

import socket
import ssl
import threading

from common.sockets_utils import enviar, recibir
from WM_WS.monitor_registry import CERT, _leer_variable, leer_password

REINTENTO = 3   # segundos entre intentos de registro
LATIDO = 2      # segundos entre mensajes de vida (VIVO#<id>); Central da la WS por perdida a los 6 s

_lock = threading.Lock()
_conexion_central = None
_ws_id = None
clave = None   # clave de cifrado que da Central en cada REG aceptado (solo en memoria)
_revocaciones = 0
_parar = threading.Event()
_reautenticar = threading.Event()

al_registrar = None   # callback sin argumentos tras cada REG aceptado
avisar = print        # WM_WS_M la cambia para que los avisos salgan también en su pantalla

# Para la pantalla web: conectada = hay socket abierto y aceptado; autenticado = alguna vez OK
estado = {"conectada": False, "autenticado": False, "central": "", "ultimo_error": "", "clave_revocada": False}


def sesion_engine():
  with _lock:
    clave_actual = clave if _conexion_central is not None else None
    return clave_actual, _revocaciones


def solicitar_reautenticacion():
  if not estado["clave_revocada"]:
    return False
  _reautenticar.set()
  avisar("Reautenticación solicitada")
  return True


def _marcar_revocada():
  global clave, _revocaciones
  with _lock:
    clave = None
    if not estado["clave_revocada"]:
      _revocaciones += 1
    estado.update(conectada=False, autenticado=False, clave_revocada=True,
                  ultimo_error="Clave revocada por Central. Reautentica desde el Monitor.")


def registrar(ip_central, puerto, ws_id, ubicacion, silencioso=False):
  """Se autentica en Central (REG) y conserva abierta la conexión mientras siga activa.
  Si falla deja el motivo en estado["ultimo_error"] y devuelve False.
  silencioso=True: no avisa del fallo (lo hace mantener_conexion, solo cuando cambia)."""
  global _conexion_central, _ws_id, clave

  estado["central"] = f"{ip_central}:{puerto}"

  # Se lee en cada intento: así, al registrarse desde el menú, no hay que reiniciar el Monitor
  password = leer_password(ws_id)
  if password is None:
    estado["ultimo_error"] = f"Imposible autenticarse: {ws_id} no está registrada (opción 1 del menú)"
    if not silencioso:
      avisar(estado["ultimo_error"])
    return False

  conexion = None
  manual = _reautenticar.is_set()
  try:
    conexion = socket.create_connection((ip_central, puerto), timeout=5)
    if _leer_variable("CENTRAL_TLS") == "1":
      # Solo nos fiamos de NUESTRO certificado (el de WM_Registry, también lo usa Central).
      # No se mira el nombre del host: el certificado ya está fijado y nadie más tiene su key.pem
      contexto = ssl.create_default_context(cafile=CERT)
      contexto.check_hostname = False
      conexion = contexto.wrap_socket(conexion)
    tipo = "REAUTENTICAR" if manual else "REG"
    enviar(conexion, f"{tipo}#{ws_id}#{ubicacion}#{password}")
    respuesta = recibir(conexion)
    if respuesta is None or not respuesta.startswith("OK#"):
      motivo = (respuesta or "sin respuesta").split("#", 1)[-1]   # "ERROR#CREDENCIALES" -> motivo
      if manual and respuesta is not None:
        _reautenticar.clear()
      if motivo == "CLAVE_REVOCADA":
        _marcar_revocada()
      else:
        estado["ultimo_error"] = f"WM_Central ha denegado el registro de {ws_id}: {motivo}"
      conexion.close()
      if not silencioso:
        avisar(estado["ultimo_error"])
      return False
    conexion.settimeout(None)
  except (OSError, ValueError):
    if conexion is not None:
      conexion.close()
    estado["ultimo_error"] = f"Imposible conectar con WM_Central ({ip_central}:{puerto})"
    if not silencioso:
      avisar(estado["ultimo_error"])
    return False

  with _lock:
    conexion_anterior = _conexion_central
    _conexion_central = conexion
    _ws_id = ws_id
    clave = respuesta.split("#", 1)[1]   # "OK#abc" -> "abc"
    estado.update(conectada=True, autenticado=True, clave_revocada=False, ultimo_error="")
  if conexion_anterior is not None:
    conexion_anterior.close()

  _reautenticar.clear()
  avisar(f"WS {ws_id} autenticada en WM_Central ({ip_central}:{puerto}).")
  if al_registrar is not None:
    al_registrar()
  return True


def _esperar_cierre(conexion):
  """Espera la desconexión o el aviso de que la sesión ha sido revocada."""
  if conexion is None:
    return
  try:
    while (mensaje := recibir(conexion)) is not None:
      if mensaje == "CLAVE_REVOCADA":
        _marcar_revocada()
        return
  except (OSError, ValueError):
    pass


def _latido():
  """Hilo: manda VIVO#<id> a Central cada LATIDO segundos mientras haya conexión.
  La guía define Desconectada como "Central NO recibe ningún mensaje de vida desde Monitor":
  sin esto, Central solo se enteraría si el socket se cierra (no si se corta la red)."""
  global _conexion_central
  while not _parar.wait(LATIDO):
    with _lock:
      if _conexion_central is None or _ws_id is None:
        continue
      try:
        enviar(_conexion_central, f"VIVO#{_ws_id}")
      except OSError:
        _conexion_central.close()   # mantener_conexion lo detecta y se vuelve a registrar
        _conexion_central = None


def mantener_conexion(ip_central, puerto, ws_id, ubicacion):
  """Hilo: se autentica en Central y lo vuelve a intentar cada REINTENTO segundos si no puede
  o si se pierde la conexión. Cada aviso sale una sola vez (hasta que cambie el motivo)."""
  global _conexion_central
  threading.Thread(target=_latido, daemon=True).start()
  ultimo_aviso = ""
  while not _parar.is_set():
    if estado["clave_revocada"] and not _reautenticar.wait(REINTENTO):
      continue
    if not registrar(ip_central, puerto, ws_id, ubicacion, silencioso=True):
      if estado["ultimo_error"] != ultimo_aviso:
        ultimo_aviso = estado["ultimo_error"]
        avisar(f"{ultimo_aviso}. Se reintenta cada {REINTENTO} s")
      _parar.wait(REINTENTO)
      continue
    ultimo_aviso = ""
    with _lock:
      conexion = _conexion_central
    _esperar_cierre(conexion)
    if _parar.is_set():
      break
    with _lock:
      if _conexion_central is conexion:
        _conexion_central = None
    if conexion is not None:
      conexion.close()
    estado["conectada"] = False
    if estado["clave_revocada"]:
      avisar(estado["ultimo_error"])
      continue
    estado["ultimo_error"] = "Conexión con WM_Central perdida"
    avisar(f"Conexión con WM_Central perdida. Se reintenta cada {REINTENTO} s")
    _parar.wait(REINTENTO)


def _notificar(mensaje):
  global _conexion_central

  with _lock:
    if _conexion_central is None:
      avisar(f"No hay conexión con Central: '{mensaje}' se enviará al reconectar.")
      return False
    try:
      enviar(_conexion_central, mensaje)
    except OSError as error:
      avisar(f"Error enviando '{mensaje}' a Central: {error}")
      _conexion_central.close()
      _conexion_central = None
      estado["conectada"] = False
      return False

  avisar(f"Notificación enviada a Central: {mensaje}")
  return True


def notificar_fuga():
  """Notifica a Central que el Engine ha detectado una fuga o avería."""
  if _ws_id is None:
    avisar("No se puede notificar una fuga todavía: la WS no está registrada.")
    return False
  return _notificar(f"FUGA#{_ws_id}")


def notificar_resuelta():
  """Notifica a Central que la avería de la WS se ha resuelto."""
  if _ws_id is None:
    avisar("No se puede notificar la resolución todavía: la WS no está registrada.")
    return False
  return _notificar(f"RESUELTA#{_ws_id}")


def cerrar_conexion():
  """Cierra limpiamente el socket para que Central marque la WS desconectada."""
  global _conexion_central, _ws_id

  _parar.set()
  _reautenticar.set()
  with _lock:
    conexion = _conexion_central
    _conexion_central = None
    _ws_id = None
  if conexion is not None:
    conexion.close()
