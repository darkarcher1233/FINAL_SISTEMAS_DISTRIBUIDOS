"""
WM_Central.py: CENTRAL, el cerebro del sistema (nombre obligatorio: WM_Central)
Responsable: Abde · Semanas 1, 2 y 3

USO
    python -m WM_Central.WM_Central <puerto_escucha> <ip_broker:puerto>
    (ejecutar desde la raíz del repo para poder importar common/)
    Panel web: http://localhost:8080  (otro puerto: variable de entorno PANEL_PORT)

SEMANA 1: solo sockets (Tarjeta: "WM_Central: servidor de sockets + registro de WS")
  - Servidor concurrente: un hilo por cada WM_WS_M conectado. SIN límite de conexiones
  - Estado en memoria: dict {ws_id: {...}} protegido con threading.Lock
  - REG#id#ubicacion#password -> autenticación: OK#<clave> si la WS está en Registry, el password
    es correcto y no está ya conectada; si no, ERROR#NO_REGISTRADA / ERROR#CREDENCIALES /
    ERROR#WS ya conectada desde otro Monitor
  - FUGA#id -> FUGA   ·   RESUELTA#id -> DISPONIBLE   ·   VIVO#id cada 2 s (latido)
  - Sin ningún mensaje del Monitor en TIMEOUT_VIDA s (o socket cerrado) -> DESCONECTADA
  - Si se cierra el socket de un Monitor -> DESCONECTADA
  - Imprimir la tabla de estados cada vez que cambie algo

SEMANA 2 (Tarjetas: "SQLite..." + "estados de riego + consumo de telemetría por Kafka")
  - Al arrancar: cargar las WS de la BD (WM_Central/db.py) -> todas DESCONECTADA
  - Cada cambio de estado -> también a la BD
  - Hilo consumidor de 'telemetria': caudal y volumen cada 1 s · FIN -> DISPONIBLE

SEMANA 3 (Tarjetas: "flujo de activación de riego" + "menú de órdenes")
  - Hilo consumidor de 'peticiones': validar operario y WS DISPONIBLE -> AUTORIZADO / DENEGADO
  - Reenviar al FO la telemetría de su riego y el RESUMEN final
  - Cada ~2 s publicar ESTADO_WS (lista de WS) en 'ordenes'
  - Menú (punto 11 del enunciado): iniciar riego / bloquear / activar, a una WS o a todas (ALL)
    -> también desde el panel web (WM_Central/panel.py + ui/panel.html)

RELEASE 2 · CIFRADO (common/crypto_utils.py)
  - Lo que manda el Engine llega en un sobre {"ws_id", "data"} cifrado con la clave de esa WS
    (la de la BD, clave_sim). abrir_sobre() lo descifra antes de procesarlo.
  - 'telemetria': solo se aceptan sobres. 'peticiones': sobre = petición de la propia WS;
    en claro = petición de un FO (los FO no cifran, lo dice el enunciado).
  - Lo que no se puede descifrar se descarta y se avisa en el log.
  - Las órdenes a una WS (REGAR, BLOQUEAR, ACTIVAR) salen cifradas con su clave
    (_emitir_orden). Si la WS no tiene clave, la orden no se envía. El resto de 'ordenes'
    (ESTADO_WS, AUTORIZADO, DENEGADO, AVISO, RESUMEN...) es para los FO y va en claro.

RELEASE 2 · TLS EN LOS SOCKETS (CENTRAL_TLS=1, lo pone docker-compose.cloud.yml)
  - El socket con cada Monitor va dentro de TLS con el mismo certificado que WM_Registry
    (WM_Registry/cert.pem y key.pem). Así el password de REG, la clave de OK#<clave> y los
    VIVO / FUGA / RESUELTA viajan cifrados.

ESTADOS: DISPONIBLE · REGANDO · FUGA · FUERA_SERVICIO · DESCONECTADA
MENSAJES: docs/PROTOCOLO.md
-------------------------------------------------------------------------------
Basado en ejemplos/servidor_concurrente.py: un hilo por cada Monitor conectado.
"""

import os
import socket
import ssl
import sys
import threading
import time
from datetime import datetime

from cryptography.fernet import Fernet

from WM_Central.db import (
    baja_operario,
    baja_ws,
    comprobar_password,
    crear_tablas,
    get_alertas_clima,
    get_auditoria,
    get_estaciones,
    get_estado_estaciones,
    get_controles_riego,
    get_lecturas_clima,
    get_operarios,
    get_ws,
    guardar_clave,
    guardar_estacion,
    guardar_operario,
    invalidar_clave,
    volumen_por_ws,
    guardar_riego,
    operario_existe,
    set_estado,
)
from WM_Central.panel import foto_estado, iniciar_panel
from common.audit import audit
from common.kafka_utils import (
    TOPIC_ORDENES,
    TOPIC_PETICIONES,
    TOPIC_TELEMETRIA,
    consumidor,
    crear_topics,
    productor,
)
from common.crypto_utils import ORDENES_WS, cifrar, descifrar
from common.sockets_utils import enviar, recibir
from common.web import Registro

DISPONIBLE = "DISPONIBLE"
REGANDO = "REGANDO"
FUGA = "FUGA"
FUERA_SERVICIO = "FUERA_SERVICIO"
DESCONECTADA = "DESCONECTADA"
ESTADOS = (DISPONIBLE, REGANDO, FUGA, FUERA_SERVICIO, DESCONECTADA)

OPERARIO_CENTRAL = "CENTRAL"   # fo_id de los riegos ordenados desde el menú / panel de Central
REINTENTO_KAFKA = 3            # segundos entre reintentos si Kafka no responde
TIMEOUT_VIDA = 6               # s sin ningún mensaje del Monitor (latido VIVO cada 2 s) -> DESCONECTADA
PETICION_CADUCA = 30           # s: una PETICION más vieja (p. ej. enviada con Central caída) se deniega

# Estado de todas las WS, en memoria (y en SQLite):
#   {ws_id: {"ubicacion", "estado", "caudal", "volumen", "operario",
#            "inicio_riego", "duracion", "ultimo_riego", "motivo_fuga"}}
estaciones = {}

# Socket del Monitor por el que se ha registrado cada WS conectada: {ws_id: conn}
# Sirve para saber qué WS pasa a DESCONECTADA cuando se cierra un socket.
conexiones = {}

# Contexto TLS del socket de los Monitor: lo crea main() si CENTRAL_TLS=1; None = sin TLS
_tls = None
CERT_DIR = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "WM_Registry")

# Último mensaje de presencia de cada operario (hora del broker).
presencia_fo = {}
TIMEOUT_FO = 12

# Hay un hilo por Monitor. El lock protege estaciones, conexiones y presencia_fo.
lock = threading.RLock()
# Mantiene el orden de PARADA, RESTAURAR_CLIMA y REGAR en la cola de órdenes.
ordenes_riego_lock = threading.Lock()

# Eventos para el panel web (los más importantes; la telemetría de cada segundo no)
eventos = Registro()

# Datos de Central que enseña el panel
info = {"kafka": "conectando", "broker": "", "puerto_sockets": 0, "inicio": time.time()}


def log(texto, nivel=None, panel=True):
    linea = f"[{time.strftime('%H:%M:%S')}] {texto}"
    print(linea, flush=True)
    if panel:
        eventos.add(texto, nivel or _nivel(texto))


def _nivel(texto):
    """Color de la línea en el registro del panel."""
    if texto.startswith("ERROR") or "-> FUGA" in texto or "motivo=FUGA" in texto:
        return "ALERTA"
    if texto.startswith("AVISO") or "DENEGAD" in texto or "-> DESCONECTADA" in texto or "-> FUERA" in texto:
        return "AVISO"
    if texto.startswith("REG") or "AUTORIZADA" in texto or "-> DISPONIBLE" in texto:
        return "OK"
    return "INFO"


def _nueva_ws(ubicacion, estado):
    return {"ubicacion": ubicacion, "estado": estado, "caudal": 0.0, "volumen": 0.0,
            "operario": None, "inicio_riego": None, "duracion": 0, "ultimo_riego": None,
            "motivo_fuga": None}


def _estado_reposo(control):
    bloqueos = ("alerta_clima", "bloqueo_manual", "clave_revocada")
    return FUERA_SERVICIO if any(control.get(campo) for campo in bloqueos) else DISPONIBLE


def _auditar_estado(ws_id, anterior, nuevo, quien="Central", ip=None):
    if anterior != nuevo:
        audit("CAMBIO_ESTADO", quien, ip, {"ws_id": ws_id, "anterior": anterior, "estado": nuevo})


def _limpiar_riego(ws):
    """Quita los datos del riego en curso. El operario NO se borra aquí: si el riego se corta
    (Monitor o Engine caídos) el FIN llega más tarde y hay que saber a qué FO mandar el RESUMEN.
    Lo borra el propio FIN."""
    ws["caudal"] = 0.0
    ws["inicio_riego"] = None
    ws["duracion"] = 0


_prod_avisos = None


def _avisar_fo(fo_id, ws_id, motivo):
    """Avisa al FO de un riego afectado por una avería o una desconexión (tipo AVISO en 'ordenes').
    El RESUMEN con el volumen real llegará cuando la WS envíe su FIN."""
    global _prod_avisos
    if not fo_id or fo_id == OPERARIO_CENTRAL or not info.get("broker"):
        return
    try:
        if _prod_avisos is None:
            _prod_avisos = productor(info["broker"], max_block_ms=5000)
        _emitir_orden(_prod_avisos, {"tipo": "AVISO", "fo_id": fo_id, "ws_id": ws_id, "motivo": motivo})
    except Exception as exc:  # noqa: BLE001 - Kafka caído: el FO lo sabrá por el RESUMEN
        log(f"AVISO: no se pudo avisar a {fo_id}: {type(exc).__name__}")


def imprimir_tabla():
    """Imprime la tabla de estados de todas las WS. Llamarla SIEMPRE con el lock cogido."""
    titulo = f"================ ESTACIONES DE RIEGO ({len(estaciones)}) ================"
    lineas = ["", titulo, f"{'ID':<10}{'UBICACION':<32}ESTADO"]
    for ws_id in sorted(estaciones):
        ws = estaciones[ws_id]
        lineas.append(f"{ws_id:<10}{ws['ubicacion'][:30]:<32}{ws['estado']}")
    if not estaciones:
        lineas.append("(todavía no hay ninguna WS registrada)")
    lineas.append("=" * len(titulo))
    print("\n".join(lineas), flush=True)


def alta_ws(ws_id, ubicacion):
    """Alta de una WS nueva en Central (menú o panel). Queda DESCONECTADA hasta que su Monitor
    se autentique con REG. Devuelve None si va bien o el motivo del error."""
    ws_id, ubicacion = ws_id.strip(), ubicacion.strip()
    if not ws_id or not ubicacion or any(c in ws_id for c in "# ") or "#" in ubicacion:
        return "Id (sin espacios ni #) y ubicación (sin #) obligatorios"
    with lock:
        if ws_id in estaciones:
            return f"{ws_id} ya está dada de alta"
        estaciones[ws_id] = _nueva_ws(ubicacion, DESCONECTADA)
        guardar_estacion(ws_id, ubicacion)
        set_estado(ws_id, DESCONECTADA)
        log(f"ALTA: {ws_id} dada de alta en {ubicacion}; esperando a que su Monitor se autentique", "OK")
        imprimir_tabla()
    return None


def eliminar_ws(ws_id, ip=None):
    """Baja de una WS desde Central (panel o menú): se borra de la BD y deja de aparecer.
    Si su Monitor está conectado se le cierra el socket; al reconectar recibe NO_REGISTRADA
    y tendrá que volver a darse de alta en Registry. Devuelve None si va bien o el motivo."""
    ws_id = ws_id.strip()
    with ordenes_riego_lock, lock:
        ws = estaciones.get(ws_id)
        if ws is None and get_ws(ws_id) is None:
            return f"{ws_id} no existe"
        if ws is not None and ws["estado"] == REGANDO:
            return f"{ws_id} está regando: espera a que termine o bloquéala antes"
        conn = conexiones.pop(ws_id, None)
        if conn is not None:
            try:
                conn.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
        estaciones.pop(ws_id, None)
        _denegaciones.pop(ws_id, None)
        baja_ws(ws_id)
        audit("BAJA", "Central", ip, {"ws_id": ws_id})
        log(f"BAJA: {ws_id} eliminada desde Central", "AVISO")
        imprimir_tabla()
    return None


def eliminar_operario(fo_id, ip=None):
    """Baja de un operario desde Central. Sus peticiones se denegarán (Operario no válido).
    Devuelve None si va bien o el motivo."""
    fo_id = fo_id.strip().lower()
    with lock:
        for ws_id, ws in estaciones.items():
            if ws["estado"] == REGANDO and str(ws.get("operario") or "").lower() == fo_id:
                return f"{fo_id.upper()} tiene un riego en curso en {ws_id}: espera a que termine"
        if not baja_operario(fo_id):
            return f"{fo_id.upper()} no existe"
        presencia_fo.pop(fo_id, None)
    audit("BAJA", "Central", ip, {"fo_id": fo_id.upper()})
    log(f"BAJA: operario {fo_id.upper()} eliminado desde Central", "AVISO")
    return None


def autenticar_ws(conn, ws_id, ubicacion, password, *, reautenticar=False):
    """REG de un Monitor: comprueba sus credenciales en la BD (las guardó Registry).
    Devuelve (motivo, clave): (None, clave) si se acepta o (motivo, None) si se deniega."""
    with lock:
        ws = get_ws(ws_id)
        if ws is None:
            return "NO_REGISTRADA", None
        if ws["password_hash"] is None or not comprobar_password(password, ws["password_hash"]):
            return "CREDENCIALES", None
        if ws["password_caduca"] is not None and time.time() > ws["password_caduca"]:
            return "CREDENCIALES_CADUCADAS", None   # hay que volver a registrarse en Registry
        if ws["clave_revocada"] and not reautenticar:
            return "CLAVE_REVOCADA", None
        if reautenticar and not ws["clave_revocada"]:
            return "CLAVE_NO_REVOCADA", None
        actual = conexiones.get(ws_id)
        if actual is conn and actual is not None:
            return "SESION_YA_ACTIVA", None
        if actual is not None:
            return "WS ya conectada desde otro Monitor", None
        clave = Fernet.generate_key().decode()
        guardar_clave(ws_id, clave)
        registrar_ws(conn, ws_id, ubicacion)
    return None, clave


def revocar_clave(ws_id, ip=None):
    """Cierra la sesión activa y exige una reautenticación explícita desde el Monitor."""
    with ordenes_riego_lock, lock:
        existente = get_ws(ws_id)
        if existente is None:
            return {"ok": False, "error": "Estación no encontrada", "codigo": 404}
        if existente["clave_revocada"]:
            return {"ok": True, "ws_id": ws_id}
        if not invalidar_clave(ws_id):
            return {"ok": False, "error": "La estación no tiene una clave activa", "codigo": 409}
        ws = estaciones.setdefault(ws_id, _nueva_ws(existente["ubicacion"], existente["estado"]))
        anterior = ws["estado"]
        ws["estado"] = FUERA_SERVICIO
        _limpiar_riego(ws)
        conn = conexiones.pop(ws_id, None)
        if conn is not None:
            try:
                enviar(conn, "CLAVE_REVOCADA")
                conn.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
        audit("CLAVE_REVOCADA", "Central", ip, {"ws_id": ws_id})
        _auditar_estado(ws_id, anterior, FUERA_SERVICIO, ip=ip)
        log(f"CLAVE REVOCADA: {ws_id} -> {FUERA_SERVICIO}", "AVISO")
    if anterior == REGANDO:
        _avisar_fo(ws.get("operario"), ws_id, "Se ha revocado la clave de la estación")
    return {"ok": True, "ws_id": ws_id}


def accion_revocar_clave(cuerpo):
    ws_id = cuerpo.get("ws_id")
    if not isinstance(ws_id, str) or not ws_id.strip():
        raise ValueError("Indica la estación")
    return revocar_clave(ws_id.strip(), cuerpo.get("ip"))


def registrar_ws(conn, ws_id, ubicacion):
    """Registra la conexión y aplica los bloqueos persistidos de la WS."""
    with lock:
        ya_existia = ws_id in estaciones
        anterior = conexiones.get(ws_id)
        ws = estaciones.setdefault(ws_id, _nueva_ws(ubicacion, DISPONIBLE))
        anterior_estado = ws["estado"] if ya_existia else DESCONECTADA
        ws["ubicacion"] = ubicacion
        guardar_estacion(ws_id, ubicacion)
        ws["estado"] = _estado_reposo(get_controles_riego(ws_id).get(ws_id, {}))
        ws["motivo_fuga"] = None
        ws["volumen"] = 0.0
        _limpiar_riego(ws)
        conexiones[ws_id] = conn
        set_estado(ws_id, ws["estado"])
        _auditar_estado(ws_id, anterior_estado, ws["estado"], ws_id)

        if ya_existia:
            log(f"REG: {ws_id} autenticada (ubicación: {ubicacion})")
        else:
            log(f"REG: nueva WS {ws_id} (ubicación: {ubicacion})")
        if anterior is not None and anterior is not conn:
            log(f"AVISO: {ws_id} ya tenía otra conexión abierta; a partir de ahora vale esta")
        imprimir_tabla()


def cargar_estaciones():
    """Restaura las estaciones persistidas y las marca desconectadas al iniciar."""
    with lock:
        for ws_id, ubicacion, _estado_anterior in get_estaciones():
            control = get_controles_riego(ws_id).get(ws_id, {})
            estado = FUERA_SERVICIO if control.get("clave_revocada") else DESCONECTADA
            estaciones[ws_id] = _nueva_ws(ubicacion, estado)
            set_estado(ws_id, estado)


def cambiar_estado(conn_o_ws_id, ws_id=None, nuevo_estado=None, *, ip=None):
    """Actualiza el estado de una WS.

    Soporta la API antigua: cambiar_estado(conn, ws_id, nuevo_estado)
    y la versión más directa del enunciado: cambiar_estado(ws_id, nuevo_estado)
    """
    if nuevo_estado is None:
        ws_id, nuevo_estado = conn_o_ws_id, ws_id
        conn = None
    else:
        conn = conn_o_ws_id

    with lock:
        if ws_id not in estaciones:
            return False
        if conn is not None and conexiones.get(ws_id) is not conn:
            return False
        control = get_controles_riego(ws_id).get(ws_id, {})
        if control.get("clave_revocada"):
            return False

        ws = estaciones[ws_id]
        estado_anterior = ws["estado"]
        afectado = None
        if nuevo_estado == estado_anterior == FUGA:
            return True   # ya se sabía (p. ej. por el FIN del riego): no se repite
        if nuevo_estado in ESTADOS:
            if nuevo_estado == DISPONIBLE:
                ws["volumen"] = 0.0
                ws["motivo_fuga"] = None
                ws["operario"] = None   # un FIN pendiente trae su propio operario
                _limpiar_riego(ws)
                nuevo_estado = _estado_reposo(control)
            elif nuevo_estado == FUGA:
                ws["motivo_fuga"] = "Avería avisada por el monitor"
                ws["caudal"] = 0.0
            ws["estado"] = nuevo_estado
            set_estado(ws_id, nuevo_estado)
            _auditar_estado(ws_id, estado_anterior, nuevo_estado, ws_id, ip)
            log(f"ESTADO: {ws_id} {estado_anterior} -> {nuevo_estado}")
            imprimir_tabla()
            afectado = ws.get("operario") if estado_anterior == REGANDO and nuevo_estado == FUGA else None
    if afectado:   # fuera del lock: enviar por Kafka puede tardar
        _avisar_fo(afectado, ws_id, "Avería en la estación: el riego se ha interrumpido")
    return True


def desconectar_ws(conn, ws_id, *, ip=None):
    """Se ha cerrado el socket de un Monitor: su WS pasa a DESCONECTADA."""
    with lock:
        # Nada que hacer si esta conexión no llegó a registrar ninguna WS (ws_id = None) o si
        # la WS ya se ha vuelto a registrar por otra conexión más nueva (esa es la que vale)
        if conexiones.get(ws_id) is not conn:
            return
        del conexiones[ws_id]
        estado_anterior = estaciones[ws_id]["estado"]
        estaciones[ws_id]["estado"] = DESCONECTADA
        _limpiar_riego(estaciones[ws_id])
        set_estado(ws_id, DESCONECTADA)
        _auditar_estado(ws_id, estado_anterior, DESCONECTADA, ws_id, ip)
        log(f"ESTADO: {ws_id} {estado_anterior} -> {DESCONECTADA}")
        imprimir_tabla()
        afectado = estaciones[ws_id].get("operario") if estado_anterior == REGANDO else None
    if afectado:
        _avisar_fo(afectado, ws_id, "La estación ha perdido su monitor: el riego termina")


def procesar_telemetria(mensaje, prod=None):
    """Actualiza el estado local y reenvía telemetría/resumen al FO correspondiente."""
    if not isinstance(mensaje, dict):
        return False

    ws_id = mensaje.get("ws_id")
    if ws_id is None:
        return False

    with lock:
        if ws_id not in estaciones:
            return False
        ws = estaciones[ws_id]

        if mensaje.get("tipo") == "TELEMETRIA":
            caudal = float(mensaje.get("caudal", ws.get("caudal", 0.0)))
            volumen = float(mensaje.get("volumen", ws.get("volumen", 0.0)))
            operario = mensaje.get("operario", ws.get("operario"))
            ws["caudal"] = caudal
            ws["volumen"] = volumen
            ws["operario"] = operario
            # Una telemetría que llega tarde no saca a la WS de FUGA / FUERA_SERVICIO
            if ws["estado"] in (DISPONIBLE, REGANDO):
                if ws["estado"] != REGANDO:
                    set_estado(ws_id, REGANDO)
                ws["estado"] = REGANDO
                if not ws.get("inicio_riego"):   # riego lanzado desde el propio Engine
                    ws["inicio_riego"] = time.time()
            log(f"TELEMETRIA: {ws_id} caudal={caudal:.2f} L/min volumen={volumen:.2f} L", panel=False)

            if prod is not None and operario:
                mensaje_fo = {
                    "tipo": "TELEMETRIA",
                    "fo_id": str(operario),
                    "ws_id": ws_id,
                    "caudal": round(caudal, 2),
                    "volumen": round(volumen, 3),
                }
                _emitir_orden(prod, mensaje_fo)
            return True

        if mensaje.get("tipo") == "FIN":
            volumen = float(mensaje.get("volumen", ws.get("volumen", 0.0)))
            motivo = mensaje.get("motivo", "FIN")
            # El Engine manda el operario en el FIN: así funciona aunque Central se haya
            # reiniciado entre medias y ya no lo tenga en memoria
            operario = mensaje.get("operario") or ws.get("operario")
            ws["operario"] = None
            if operario is not None:
                inicio = mensaje.get("inicio") or datetime.now().strftime("%Y-%m-%dT%H:%M:%S")
                fin = mensaje.get("fin") or datetime.now().strftime("%Y-%m-%dT%H:%M:%S")
                guardar_riego(ws_id, operario, inicio, fin, volumen)
            _limpiar_riego(ws)
            ws["volumen"] = volumen
            ws["ultimo_riego"] = time.time()
            # Si el riego acabó por FUGA o BLOQUEO la WS se queda en ese estado. El FIN por FUGA
            # suele llegar (Kafka) antes que el aviso del Monitor (socket): se pasa ya a FUGA
            if ws["estado"] == REGANDO:
                control = get_controles_riego(ws_id).get(ws_id, {})
                ws["estado"] = FUGA if motivo == "FUGA" else _estado_reposo(control)
                if motivo == "FUGA":
                    ws["motivo_fuga"] = "Fuga detectada durante el riego"
                set_estado(ws_id, ws["estado"])
                _auditar_estado(ws_id, REGANDO, ws["estado"], ws_id)
            log(f"FIN: {ws_id} motivo={motivo} volumen={volumen:.2f} L -> {ws['estado']}")
            imprimir_tabla()

            if prod is not None and operario:
                resumen = {
                    "tipo": "RESUMEN",
                    "fo_id": str(operario),
                    "ws_id": ws_id,
                    "volumen": round(volumen, 3),
                    "duracion": mensaje.get("duracion", 0),
                    "motivo": motivo,
                }
                _emitir_orden(prod, resumen)
            return True

        return False


def _cifrar_orden(mensaje):
    """Mete una orden para una WS en un sobre cifrado con la clave de esa WS (la de la BD).
    Devuelve None (y lo avisa) si la WS no tiene clave: no se ha autenticado o se le revocó."""
    ws_id = mensaje.get("ws_id")
    ws = get_ws(ws_id) if isinstance(ws_id, str) else None
    clave = ws["clave_sim"] if ws is not None else None
    if not clave:
        log(f"AVISO: orden {mensaje.get('tipo')} para {ws_id} no enviada: la WS no tiene clave", "AVISO")
        return None
    return cifrar(clave, ws_id, mensaje)


def _emitir_orden(prod, mensaje):
    """Envía un mensaje al topic 'ordenes' usando el productor indicado.
    Las órdenes a una WS (ORDENES_WS) se cifran; los mensajes para los FO van en claro."""
    if mensaje is None or not isinstance(mensaje, dict):
        return None
    if prod is None:
        return None
    enviado = mensaje
    if mensaje.get("tipo") in ORDENES_WS:
        enviado = _cifrar_orden(mensaje)
        if enviado is None:
            return None
    prod.send(TOPIC_ORDENES, enviado)
    prod.flush()
    return mensaje


def _emitir_con(prod, broker, *mensajes):
    """Emite los mensajes con prod o, si no hay, con un productor temporal sobre broker."""
    cerrar = prod is None and broker is not None
    if cerrar:
        prod = productor(broker)
    try:
        for mensaje in mensajes:
            _emitir_orden(prod, mensaje)
    finally:
        if cerrar:
            prod.close()


def _mensaje_estado_ws():
    with lock:
        estaciones_snapshot = [
            {
                "ws_id": ws_id,
                "ubicacion": ws.get("ubicacion", ""),
                "estado": ws.get("estado", DISPONIBLE),
                "caudal": ws.get("caudal", 0.0),
                "volumen": ws.get("volumen", 0.0),
                "operario": ws.get("operario"),
                "motivo_fuga": ws.get("motivo_fuga"),
            }
            for ws_id, ws in sorted(estaciones.items())
        ]
    return {"tipo": "ESTADO_WS", "estaciones": estaciones_snapshot}


def publicar_estado_ws(prod=None, broker: str | None = None):
    """Publica la instantánea del estado de todas las WS en el topic 'ordenes'."""
    if prod is None and broker is None:
        return None
    mensaje = _mensaje_estado_ws()
    _emitir_con(prod, broker, mensaje)
    return mensaje


def orden_ws(ws_id, tipo, prod=None, **extra):
    """Envía una orden concreta a una WS."""
    mensaje = {"tipo": tipo, "ws_id": ws_id, **extra}
    _emitir_orden(prod, mensaje)
    return mensaje


def _orden_clima(ws_id, alerta, clave):
    tipo = "PARADA" if alerta else "RESTAURAR_CLIMA"
    return cifrar(clave, ws_id, {"tipo": tipo, "ws_id": ws_id})   # sobre {"ws_id", "data"}


def sincronizar_clima(prod):
    """Aplica las alertas de API_Central y sincroniza los Engines autenticados."""
    with ordenes_riego_lock:
        with lock:
            ordenes = []
            for ws_id, control in get_controles_riego().items():
                ws = estaciones.get(ws_id)
                if ws is None or ws["estado"] == DESCONECTADA:
                    continue
                anterior = ws["estado"]
                if anterior in (DISPONIBLE, FUERA_SERVICIO):
                    nuevo = _estado_reposo(control)
                    if anterior != nuevo:
                        set_estado(ws_id, nuevo)
                        ws["estado"] = nuevo
                        log(f"CLIMA: {ws_id} {anterior} -> {nuevo}")
                        _auditar_estado(ws_id, anterior, nuevo, "WM_W")
                clave = control["clave_sim"]
                if prod is not None and ws_id in conexiones and clave:
                    # Se reenvía el estado para que lo reciba un Engine que acaba de conectarse.
                    ordenes.append(_orden_clima(ws_id, control["alerta_clima"], clave))

        entregas = [prod.send(TOPIC_ORDENES, orden) for orden in ordenes]
        for entrega in entregas:
            entrega.get(timeout=5)


def bloquear_estacion(ws_id, prod=None, broker: str | None = None):
    """Bloquea la estación: la marca FUERA_SERVICIO y envía orden BLOQUEAR."""
    if not ws_id:
        return False

    with lock:
        if ws_id not in estaciones or estaciones[ws_id]["estado"] == DESCONECTADA:
            return False
        anterior = estaciones[ws_id]["estado"]
        nuevo = FUGA if anterior == FUGA else FUERA_SERVICIO
        estaciones[ws_id]["estado"] = nuevo
        estaciones[ws_id]["caudal"] = 0.0
        set_estado(ws_id, nuevo, bloqueo_manual=True)
        _auditar_estado(ws_id, anterior, nuevo)
        log(f"ORDEN CENTRAL: {ws_id} {anterior} -> {nuevo}")
        imprimir_tabla()

    _emitir_con(prod, broker, {"tipo": "BLOQUEAR", "ws_id": ws_id})
    return True


def activar_estacion(ws_id, prod=None, broker: str | None = None):
    """Retira el bloqueo manual y conserva las restricciones de clima y avería."""
    if not ws_id:
        return False

    with lock:
        if ws_id not in estaciones or estaciones[ws_id]["estado"] == DESCONECTADA:
            return False
        control = get_controles_riego(ws_id).get(ws_id, {})
        if not control.get("bloqueo_manual"):
            return False
        ws = estaciones[ws_id]
        anterior = ws["estado"]
        if anterior == FUERA_SERVICIO and not control.get("alerta_clima") and not control.get("clave_revocada"):
            ws["estado"] = DISPONIBLE
            ws["volumen"] = 0.0
            _limpiar_riego(ws)
        set_estado(ws_id, ws["estado"], bloqueo_manual=False)
        _auditar_estado(ws_id, anterior, ws["estado"])
        log(f"ORDEN CENTRAL: {ws_id} {anterior} -> {ws['estado']}")
        imprimir_tabla()

    _emitir_con(prod, broker, {"tipo": "ACTIVAR", "ws_id": ws_id})
    return True


def procesar_peticion(datos, prod=None, broker: str | None = None, desde_central=False):
    """Procesa una PETICION y decide si autoriza o deniega el riego.

    desde_central=True: la ordena el operador de Central (menú / panel), sin operario de la BD.
    Devuelve True si se autoriza.
    """
    if not isinstance(datos, dict):
        return False
    if datos.get("tipo") != "PETICION":
        return False

    fo_id = str(datos.get("fo_id", "")).strip()
    ws_id = str(datos.get("ws_id", "")).strip()
    ip = datos.get("ip") if isinstance(datos.get("ip"), str) else None
    try:
        duracion = int(datos.get("duracion", 0))
    except (TypeError, ValueError):
        duracion = 0

    if not fo_id or not ws_id or duracion <= 0:
        motivo = "Petición inválida"
    elif not desde_central and not operario_existe(fo_id.lower()):
        motivo = "Operario no válido"
    else:
        with ordenes_riego_lock:
            with lock:
                motivo, clave = _reservar_riego(ws_id, fo_id, duracion)
            if motivo is None:
                # La cancelación puede llegar antes del siguiente ciclo de sincronización.
                clima = _orden_clima(ws_id, False, clave) if clave else None
                _emitir_con(
                    prod, broker, clima,
                    {"tipo": "REGAR", "ws_id": ws_id, "duracion": duracion, "operario": fo_id},
                    {"tipo": "AUTORIZADO", "fo_id": fo_id, "ws_id": ws_id, "duracion": duracion},
                )
                audit("RIEGO_AUTORIZADO", fo_id, ip, {"ws_id": ws_id, "duracion": duracion})
                return True

    audit("RIEGO_DENEGADO", fo_id or "Desconocido", ip, {"ws_id": ws_id, "motivo": motivo})
    log(f"PETICION DENEGADA: {fo_id or '?'} -> {ws_id or '?'}: {motivo}")
    _emitir_con(prod, broker, {"tipo": "DENEGADO", "fo_id": fo_id, "ws_id": ws_id, "motivo": motivo})
    return False


def _reservar_riego(ws_id, fo_id, duracion):
    ws = estaciones.get(ws_id)
    if ws is None:
        return "La WS no existe", None
    control = get_controles_riego(ws_id).get(ws_id, {})
    if control.get("clave_revocada"):
        return "WS fuera de servicio por clave revocada", None
    if control.get("alerta_clima"):
        return "WS fuera de servicio por alerta climática", None
    if ws["estado"] != DISPONIBLE:
        return f"WS en estado {ws['estado']}", None

    ws.update(estado=REGANDO, operario=fo_id, inicio_riego=time.time(), duracion=duracion, volumen=0.0)
    set_estado(ws_id, REGANDO)
    _auditar_estado(ws_id, DISPONIBLE, REGANDO, fo_id)
    log(f"PETICION AUTORIZADA: {fo_id} -> {ws_id} durante {duracion}s")
    imprimir_tabla()
    return None, control.get("clave_sim")


def ordenar(accion, ws_id, broker, duracion=0):
    """Orden del operador de Central (menú o panel) a una WS o a todas ('ALL' / '*').

    Devuelve (hechas, total): cuántas WS la han aceptado de cuántas se intentó.
    """
    with lock:
        ids = sorted(estaciones) if ws_id in ("ALL", "*") else [ws_id]
    if accion == "regar":
        hechas = sum(
            procesar_peticion({"tipo": "PETICION", "fo_id": OPERARIO_CENTRAL, "ws_id": ws,
                               "duracion": duracion}, broker=broker, desde_central=True)
            for ws in ids
        )
        return hechas, len(ids)
    funcion = {"bloquear": bloquear_estacion, "activar": activar_estacion}.get(accion)
    if funcion is None:
        raise ValueError(f"Orden desconocida: {accion}")
    prod = productor(broker)
    try:
        hechas = sum(funcion(ws, prod=prod) for ws in ids)
    finally:
        prod.close()
    return hechas, len(ids)


def _consumir(broker, topic, group_id, procesar):
    """Bucle de un consumidor de Kafka: si Kafka cae, se reintenta cada pocos segundos.

    No se pierde ninguna transacción: el offset (por dónde va leyendo el grupo) se confirma
    con commit() DESPUÉS de procesar cada mensaje. Si Central cae a mitad, al volver Kafka le
    entrega otra vez desde el último mensaje confirmado, incluidos los que llegaron mientras
    estaba caída (FIN de riegos, PETICION...).
    procesar(datos, registro): registro es el mensaje de Kafka (para su hora, registro.timestamp)."""
    while True:
        consumer = None
        try:
            # session 6 s (por defecto 45): tras reiniciar Central, se recupera antes el grupo
            consumer = consumidor(broker, topic, group_id=group_id, enable_auto_commit=False,
                                  session_timeout_ms=6000, heartbeat_interval_ms=2000)
            for mensaje in consumer:
                if isinstance(mensaje.value, dict):
                    try:
                        procesar(mensaje.value, mensaje)
                    except Exception as exc:  # noqa: BLE001
                        log(f"ERROR procesando mensaje de '{topic}': {exc}")
                consumer.commit()   # ya procesado: Kafka puede olvidar que nos lo debe
        except Exception as exc:  # noqa: BLE001 - se trata como error de sistema en la consola
            log(f"ERROR Kafka '{topic}' ({broker}): {exc}. Reintentando en {REINTENTO_KAFKA} s")
        finally:
            if consumer is not None:
                try:
                    consumer.close()
                except Exception:  # noqa: BLE001
                    pass
        time.sleep(REINTENTO_KAFKA)


def asegurar_topics(broker):
    """Hilo: crea los topics del sistema si no existen. Si Kafka aún no responde
    (p. ej. arrancan a la vez en la EC2), lo reintenta cada pocos segundos."""
    while True:
        try:
            creados = crear_topics(broker)
            if creados:
                log(f"Topics creados en Kafka: {', '.join(creados)}", "OK")
            return
        except Exception as exc:  # noqa: BLE001
            print(f"[{time.strftime('%H:%M:%S')}] Topics: Kafka aún no responde "
                  f"({type(exc).__name__}); reintentando", flush=True)
            time.sleep(REINTENTO_KAFKA)


def abrir_sobre(datos, topic):
    """Descifra un sobre {"ws_id", "data"} con la clave de esa WS guardada en la BD.
    Devuelve el mensaje o None (y lo avisa) si no se puede confiar en él."""
    ws_id = datos.get("ws_id")
    ws = get_ws(ws_id) if isinstance(ws_id, str) else None
    clave = ws["clave_sim"] if ws is not None else None
    mensaje = descifrar(clave, datos)
    if mensaje is None:
        audit("MSG_DESCIFRADO_KO", ws_id if isinstance(ws_id, str) else "Desconocido", params={"canal": topic})
        log(f"AVISO: mensaje de '{topic}' descartado: no se puede descifrar (WS {ws_id!r})", "AVISO")
    return mensaje


def _telemetria_cifrada(datos, prod):
    """En 'telemetria' solo escriben las WS: todo tiene que llegar cifrado."""
    if "data" not in datos:
        ws_id = datos.get("ws_id")
        audit("MSG_DESCIFRADO_KO", ws_id if isinstance(ws_id, str) else "Desconocido",
              params={"canal": TOPIC_TELEMETRIA})
        log(f"AVISO: mensaje de 'telemetria' sin cifrar descartado (WS {datos.get('ws_id')!r})", "AVISO")
        return
    mensaje = abrir_sobre(datos, TOPIC_TELEMETRIA)
    if mensaje is not None:
        procesar_telemetria(mensaje, prod=prod)


def consumir_telemetria(broker):
    """Hilo consumidor del topic 'telemetria' de Kafka."""
    prod = productor(broker)
    _consumir(broker, TOPIC_TELEMETRIA, "central_telemetria",
              lambda datos, _registro: _telemetria_cifrada(datos, prod))


def peticion_caducada(timestamp_ms, ahora=None):
    """True si la PETICION se envió hace más de PETICION_CADUCA segundos (timestamp de Kafka)."""
    if not timestamp_ms or timestamp_ms < 0:
        return False
    return (ahora if ahora is not None else time.time()) - timestamp_ms / 1000 > PETICION_CADUCA


def procesar_peticion_kafka(datos, timestamp_ms, prod=None, broker=None):
    """Procesa un latido de FO o una petición de riego recibida de Kafka."""
    if isinstance(datos, dict) and datos.get("tipo") == "FO_VIVO":
        fo_id = datos.get("fo_id")
        if (isinstance(fo_id, str) and timestamp_ms and timestamp_ms > 0
                and time.time() - timestamp_ms / 1000 < TIMEOUT_FO
                and operario_existe(fo_id.lower())):
            with lock:
                fo_id = fo_id.lower()
                ultimo = presencia_fo.get(fo_id, 0)
                presencia_fo[fo_id] = max(ultimo, timestamp_ms / 1000)
        return False

    if isinstance(datos, dict) and datos.get("tipo") == "PETICION" and peticion_caducada(timestamp_ms):
        fo_id, ws_id = str(datos.get("fo_id", "")), str(datos.get("ws_id", ""))
        motivo = "Petición caducada: WM_Central no estaba disponible cuando se envió"
        ip = datos.get("ip") if isinstance(datos.get("ip"), str) else None
        audit("RIEGO_DENEGADO", fo_id, ip, {"ws_id": ws_id, "motivo": motivo})
        log(f"PETICION DENEGADA: {fo_id or '?'} -> {ws_id or '?'}: {motivo}")
        _emitir_con(prod, broker, {"tipo": "DENEGADO", "fo_id": fo_id, "ws_id": ws_id, "motivo": motivo})
        return False
    return procesar_peticion(datos, prod=prod, broker=broker)


def _peticion_quizas_cifrada(datos, timestamp_ms, broker):
    """Sobre cifrado = petición hecha desde la propia WS; en claro = petición de un FO."""
    if "data" in datos:
        datos = abrir_sobre(datos, TOPIC_PETICIONES)
        if datos is None:
            return
    procesar_peticion_kafka(datos, timestamp_ms, broker=broker)


def consumir_peticiones(broker):
    """Hilo consumidor del topic 'peticiones' de Kafka: valida riegos y reenvía autorizaciones."""
    _consumir(broker, TOPIC_PETICIONES, "central_peticiones",
              lambda datos, registro: _peticion_quizas_cifrada(datos, registro.timestamp, broker))


def menu(broker):
    """Menú interactivo del operador de Central para gestión manual de las estaciones."""
    ayuda = ("1 iniciar  2 bloquear  3 activar  4 estado  5 alta WS  6 revocar clave  "
             "7 eliminar WS  8 eliminar operario  0 salir")
    print(ayuda)
    while True:
        try:
            opcion = input("> ").strip().lower()
        except (EOFError, KeyboardInterrupt):
            print("[Central] sin teclado: las órdenes se dan desde el panel web")
            break

        try:
            if opcion in ("1", "iniciar"):
                ws_id = input("ws_id (o ALL): ").strip() or "ALL"
                try:
                    duracion = int(input("duracion (segundos): ").strip())
                    if duracion <= 0:
                        raise ValueError
                except ValueError:
                    print("duracion invalida, debe ser un entero > 0")
                    continue
                hechas, total = ordenar("regar", ws_id, broker, duracion)
                print(f"riego autorizado en {hechas} de {total} WS")

            elif opcion in ("2", "bloquear", "3", "activar"):
                accion = "bloquear" if opcion in ("2", "bloquear") else "activar"
                ws_id = input("ws_id (o ALL): ").strip() or "ALL"
                hechas, total = ordenar(accion, ws_id, broker)
                print(f"{accion}: {hechas} de {total} WS")

            elif opcion in ("4", "estado", "e"):
                with lock:
                    imprimir_tabla()

            elif opcion in ("5", "alta"):
                ws_id = input("ws_id nuevo: ").strip()
                ubicacion = input("ubicación (parque o jardín): ").strip()
                error = alta_ws(ws_id, ubicacion)
                print(error or f"{ws_id} dada de alta: ya puede conectarse su Monitor")

            elif opcion in ("6", "revocar"):
                resultado = accion_revocar_clave({"ws_id": input("ws_id: ")})
                print("Clave revocada" if resultado["ok"] else resultado["error"])
            elif opcion in ("7", "eliminar"):
                ws_id = input("ws_id a eliminar: ").strip()
                print(eliminar_ws(ws_id) or f"{ws_id} eliminada")
            elif opcion == "8":
                fo_id = input("operario a eliminar: ").strip()
                print(eliminar_operario(fo_id) or f"Operario {fo_id.upper()} eliminado")
            elif opcion in ("0", "q", "salir"):
                print("[Central] saliendo del menú")
                break
            else:
                print(ayuda)
        except Exception as exc:  # noqa: BLE001 - p. ej. Kafka caído
            print(f"No se pudo hacer: {exc}")


def publicar_estado_periodico(broker, pausa=2.0):
    """Publica ESTADO_WS cada 2 s para que los FO sepan qué estaciones están disponibles.
    De paso sirve de latido para saber si Kafka responde (lo enseña el panel)."""
    prod = None
    avisado = False   # ya se ha avisado de que Kafka no responde: no repetirlo cada 2 s
    while True:
        try:
            if prod is None:
                prod = productor(broker, max_block_ms=5000)
            sincronizar_clima(prod)
            # .get(): espera la confirmación del broker (máx. 5 s) para saber si Kafka responde
            prod.send(TOPIC_ORDENES, _mensaje_estado_ws()).get(timeout=5)
            if info["kafka"] != "conectado":
                log(f"Kafka conectado ({broker})", "OK")
            info["kafka"] = "conectado"
            avisado = False
        except Exception as exc:  # noqa: BLE001
            if not avisado:
                if info["kafka"] == "conectando":   # nunca ha conectado: Kafka está arrancando
                    log(f"AVISO: esperando a Kafka ({broker}); se reintenta solo")
                else:
                    log(f"ERROR Kafka ({broker}): {type(exc).__name__}. Se reintenta solo")
                    info["kafka"] = "sin conexión"
                avisado = True
            if prod is not None:
                try:
                    prod.close()
                except Exception:  # noqa: BLE001
                    pass
            prod = None
        time.sleep(pausa)


# ---------------------- Panel web --------------------------------------------
def estado_panel():
    ahora = time.time()
    with lock:
        monitores = len(conexiones)
        conectados = {id_fo for id_fo, visto in presencia_fo.items() if ahora - visto < TIMEOUT_FO}
    central = {**info, "monitores": monitores}
    foto = foto_estado(estaciones, lock, eventos, central, get_operarios(), volumen_por_ws())
    foto["operarios_conectados"] = [fo for fo in foto["operarios"] if fo["id"].lower() in conectados]
    registro = {ws["id"]: ws for ws in get_estado_estaciones()}
    lecturas = get_lecturas_clima()
    for ws in foto["estaciones"]:
        ws["lectura_clima"] = lecturas.get(ws["id"])
        datos = registro.get(ws["id"], {})
        for campo in ("registrada", "autenticada", "token_activo", "alerta_clima", "bloqueo_manual", "clave_revocada"):
            ws[campo] = datos.get(campo, False)
    foto["clima"] = get_alertas_clima(limite_historial=30)
    foto["auditoria"] = [
        {"fecha": evento["fecha"], "quien": evento["quien"], "accion": evento["accion"]}
        for evento in get_auditoria(30)
    ]
    return foto


def accion_orden(cuerpo):
    """POST /api/orden desde el panel."""
    accion = cuerpo.get("accion")
    ws_id = str(cuerpo.get("ws") or "").strip()
    if not ws_id:
        raise ValueError("Falta la estación")
    duracion = 0
    if accion == "regar":
        try:
            duracion = int(cuerpo.get("duracion") or 0)
        except (TypeError, ValueError):
            duracion = 0
        if not 0 < duracion <= 3600:
            raise ValueError("La duración debe estar entre 1 y 3600 s")
    if info["kafka"] != "conectado":
        raise ValueError("Kafka no responde: las órdenes no llegarían a las estaciones")
    hechas, total = ordenar(accion, ws_id, info["broker"], duracion)
    if total == 0:
        raise ValueError("No hay estaciones")
    nombre = "todas las estaciones" if ws_id in ("*", "ALL") else ws_id
    verbo = {"regar": "Riego autorizado", "bloquear": "Bloqueada", "activar": "Activada"}[accion]
    if hechas == 0:
        raise ValueError(f"{nombre}: no está en un estado que lo permita")
    return {"ok": True, "mensaje": f"{verbo}: {nombre} ({hechas} de {total})" if total > 1 else f"{verbo}: {nombre}"}


def accion_alta_ws(cuerpo):
    """POST /api/estaciones: alta de una WS."""
    ws_id = str(cuerpo.get("id") or "").strip()
    error = alta_ws(ws_id, str(cuerpo.get("ubicacion") or ""))
    if error:
        raise ValueError(error)
    return {"ok": True, "mensaje": f"{ws_id} dada de alta: ya puede conectarse su Monitor"}


def accion_operario(cuerpo):
    """POST /api/operarios: alta de un operario."""
    fo_id = str(cuerpo.get("id") or "").strip()
    nombre = str(cuerpo.get("nombre") or "").strip()
    if not fo_id or not nombre or "#" in fo_id or " " in fo_id:
        raise ValueError("Id (sin espacios) y nombre obligatorios")
    guardar_operario(fo_id, nombre)
    log(f"Operario {fo_id.upper()} dado de alta ({nombre})", "OK")
    return {"ok": True, "mensaje": f"Operario {fo_id.upper()} dado de alta"}


def accion_baja_ws(cuerpo):
    """POST /api/baja-estacion: {"id"} elimina una WS."""
    ws_id = str(cuerpo.get("id") or "").strip()
    if not ws_id:
        raise ValueError("Falta la estación")
    error = eliminar_ws(ws_id)
    if error:
        raise ValueError(error)
    return {"ok": True, "mensaje": f"{ws_id} eliminada"}


def accion_baja_operario(cuerpo):
    """POST /api/baja-operario: {"id"} elimina un operario."""
    fo_id = str(cuerpo.get("id") or "").strip()
    if not fo_id:
        raise ValueError("Falta el operario")
    error = eliminar_operario(fo_id)
    if error:
        raise ValueError(error)
    return {"ok": True, "mensaje": f"Operario {fo_id.upper()} eliminado"}


# ---------------------- Sockets con los Monitor -------------------------------
# Última denegación avisada por WS: un Monitor denegado reintenta cada 3 s y no queremos
# una línea nueva en la consola y en el panel cada vez, solo cuando cambia el motivo.
_denegaciones = {}


def atender_monitor(conn, addr):
    """Hilo que atiende a un WM_WS_M mientras su socket siga abierto."""
    origen = f"{addr[0]}:{addr[1]}"
    # El Monitor manda VIVO#<id> cada 2 s: si en TIMEOUT_VIDA s no llega NADA, recibir() lanza
    # TimeoutError y la WS pasa a DESCONECTADA aunque el socket no se haya cerrado (cable, red...)
    conn.settimeout(TIMEOUT_VIDA)
    ws_id = None  # la WS de este Monitor: se sabe cuando llega su REG

    try:
        if _tls is not None:
            conn = _tls.wrap_socket(conn, server_side=True)   # handshake TLS en este hilo
        while True:
            msg = recibir(conn)
            if msg is None:  # el Monitor ha cerrado el socket
                break
            partes = msg.split("#")

            if partes[0] in ("REG", "REAUTENTICAR"):
                # REG#<id_ws>#<ubicacion>#<password>  ->  se responde OK#<clave> o ERROR#<motivo>
                if len(partes) != 4 or "" in partes:
                    # El mensaje no se escribe en el log: lleva el password
                    log(f"REG rechazado desde {origen}: formato incorrecto", "AVISO")
                    audit("AUTH_KO", "Monitor", addr[0], {"motivo": "FORMATO"})
                    enviar(conn, "ERROR#Formato incorrecto, se esperaba REG#<id_ws>#<ubicacion>#<password>")
                elif ws_id is not None and partes[1] != ws_id:
                    log(f"REG rechazado desde {origen}: esta conexión ya es la de {ws_id}", "AVISO")
                    audit("AUTH_KO", ws_id, addr[0], {"motivo": "ID_NO_COINCIDE"})
                    enviar(conn, f"ERROR#Esta conexion ya esta registrada como {ws_id}")
                else:
                    reautenticacion = partes[0] == "REAUTENTICAR"
                    motivo, clave = autenticar_ws(conn, partes[1], partes[2], partes[3], reautenticar=reautenticacion)
                    if motivo is None:
                        ws_id = partes[1]
                        _denegaciones.pop(ws_id, None)
                        audit("AUTH_OK", ws_id, addr[0], {"reautenticacion": reautenticacion})
                        log(f"CONEXION del Monitor de {ws_id} desde {origen}", panel=False)
                        enviar(conn, f"OK#{clave}")
                    else:
                        if _denegaciones.get(partes[1]) != motivo:
                            audit("AUTH_KO", partes[1], addr[0], {"motivo": motivo})
                            _denegaciones[partes[1]] = motivo
                            log(f"REG DENEGADO: {partes[1]} desde {origen}: {motivo} "
                                "(el Monitor reintentará; no se repite el aviso)", "AVISO")
                        enviar(conn, f"ERROR#{motivo}")

            elif partes[0] == "VIVO":
                pass   # latido del Monitor: basta con haberlo recibido (reinicia el timeout)

            elif partes[0] in ("FUGA", "RESUELTA") and len(partes) == 2:
                # FUGA#<id_ws> -> FUGA  ·  RESUELTA#<id_ws> -> DISPONIBLE  (no se responde nada)
                nuevo_estado = FUGA if partes[0] == "FUGA" else DISPONIBLE
                if cambiar_estado(conn, partes[1], nuevo_estado, ip=addr[0]):
                    audit(partes[0], partes[1], addr[0])
                else:
                    log(f"AVISO: '{msg}' desde {origen} ignorado: esa WS no se ha registrado por esta conexión")

            else:
                log(f"AVISO: mensaje no válido desde {origen}")
                audit("ERROR", ws_id or "Monitor", addr[0], {"motivo": "Mensaje no válido"})

    except TimeoutError:
        if ws_id is not None:
            log(f"AVISO: sin mensajes de vida del Monitor de {ws_id} en {TIMEOUT_VIDA} s")
    except (OSError, ValueError) as e:
        # OSError: la conexión se ha cortado de golpe · ValueError: la cabecera no es un número
        if isinstance(e, ssl.SSLError):
            log(f"AVISO: conexión TLS rechazada desde {origen} ({e.reason})", "AVISO")
        elif ws_id is not None:
            log(f"AVISO: conexión con el Monitor de {ws_id} cortada ({type(e).__name__})")
    finally:
        conn.close()
        if ws_id is not None:
            log(f"CONEXION CERRADA del Monitor de {ws_id} ({origen})", panel=False)
        desconectar_ws(conn, ws_id, ip=addr[0])


def main():
    if len(sys.argv) != 3:
        print("USO: python -m WM_Central.WM_Central <puerto_escucha> <ip_broker:puerto>")
        sys.exit(1)

    try:
        puerto = int(sys.argv[1])
        ip_broker, puerto_broker = sys.argv[2].rsplit(":", 1)
        if not 0 < puerto < 65536 or ip_broker == "" or not 0 < int(puerto_broker) < 65536:
            raise ValueError
    except ValueError:
        print("Argumentos incorrectos. Ejemplo: python -m WM_Central.WM_Central 5050 127.0.0.1:9092")
        sys.exit(1)
    broker = sys.argv[2]
    info["broker"] = broker
    global _tls
    if os.environ.get("CENTRAL_TLS") == "1":
        _tls = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        _tls.load_cert_chain(os.path.join(CERT_DIR, "cert.pem"), os.path.join(CERT_DIR, "key.pem"))
    info["puerto_sockets"] = puerto

    servidor = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    try:
        servidor.bind(("", puerto))  # "" = todas las interfaces (hace falta en Docker/Railway)
    except OSError as e:
        print(f"No se puede escuchar en el puerto {puerto}: {e}")
        sys.exit(1)
    servidor.listen()
    # accept() se despierta cada segundo: en Windows, si se queda bloqueado, Ctrl+C no lo para
    servidor.settimeout(1)

    crear_tablas()
    cargar_estaciones()
    log(f"WM_Central escuchando en el puerto {puerto} {'con TLS' if _tls else 'SIN TLS'} "
        f"(broker Kafka {broker})", "OK")
    with lock:
        imprimir_tabla()

    for hilo in (asegurar_topics, consumir_telemetria, consumir_peticiones, publicar_estado_periodico, menu):
        threading.Thread(target=hilo, args=(broker,), daemon=True).start()

    # panel web: http://localhost:8080 (PANEL_PORT)
    iniciar_panel(estado_panel, {"orden": accion_orden, "operarios": accion_operario,
                                 "estaciones": accion_alta_ws, "baja-estacion": accion_baja_ws,
                                 "baja-operario": accion_baja_operario},
                  acciones_privadas={"revocar-clave": accion_revocar_clave})

    try:
        while True:
            try:
                conn, addr = servidor.accept()
            except socket.timeout:
                continue  # nadie se ha conectado en este segundo: seguir esperando
            # Un hilo por Monitor y sin límite de conexiones.
            # daemon=True: los hilos no impiden que el programa termine con Ctrl+C
            threading.Thread(target=atender_monitor, args=(conn, addr), daemon=True).start()
    except KeyboardInterrupt:
        log("WM_Central detenida (Ctrl+C)")
    finally:
        servidor.close()


if __name__ == "__main__":
    main()
