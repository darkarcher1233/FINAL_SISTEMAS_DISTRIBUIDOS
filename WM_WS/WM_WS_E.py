"""
WM_WS_E.py: ENGINE de la Watering Station (nombre obligatorio: WM_WS_E)
Responsable: Vlad · Semanas 1 (sockets) y 2 (riego + Kafka)

USO
    python -m WM_WS.WM_WS_E <ip_broker:puerto> <ip_monitor:puerto>
    Pantalla web: la URL sale por consola (otro puerto: variable de entorno WEB_PORT)

SOCKETS (semana 1)
  - Conecta por socket al Monitor y recibe  ID#<ws_id>[#<ubicacion>].
  - CLAVE#<clave> del Monitor: guarda la clave de cifrado de Central (Release 2).
  - Hilo conexion_monitor: responde a HC con OK o KO según 'averia'. Si el Monitor se cae,
    se reintenta la conexión cada pocos segundos.

KAFKA (semana 2)
  - Hilo consumidor del topic 'ordenes' (group_id=f"ws_{ws_id}", auto_offset_reset="latest")
    que procesa SOLO los mensajes dirigidos a su ws_id:
        REGAR    (duracion, operario)   -> inicia riego
        BLOQUEAR                        -> bloquea la estación y para el riego
        ACTIVAR                         -> desbloquea la estación
  - Riego = hilo que cada 1 s calcula caudal aleatorio (15-25 L/min),
    acumula volumen y publica TELEMETRIA en el topic 'telemetria'.
  - CIFRADO (Release 2): TELEMETRIA, FIN y PETICION van cifrados con la clave de Central en
    un sobre {"ws_id", "data"} (common/crypto_utils.py). Sin clave no se envían: la
    TELEMETRIA se salta, el FIN se guarda y se reintenta, la PETICION da error.
    Las órdenes REGAR / BLOQUEAR / ACTIVAR llegan cifradas y se descifran con la misma clave;
    si llegan en claro o no se pueden descifrar, se descartan.
  - El riego termina por: tiempo agotado · tecla 's' · averia · orden BLOQUEAR · Monitor perdido
        -> publica FIN (operario, volumen, duracion, motivo)

RESILIENCIA
  - Sin Monitor (socket cerrado o 3 s sin HC): corta el riego (FIN motivo MONITOR) y no admite
    riegos, ni manuales: "WS AVERIADA". Se reconecta solo.
  - El riego en curso se guarda cada segundo en DATOS_DIR/riego_<ws>.json. Si el Engine cae,
    al volver envía el FIN con lo regado (motivo AVERIA). Un FIN que no se pudo enviar (Kafka
    caído) se guarda como fin_pendiente_*.json y se reintenta.
  - Central caída (sin ESTADO_WS en 6 s): "Imposible conectar con WM_Central"; el riego en
    curso sigue hasta el final, pero no se pueden pedir riegos nuevos.

MENÚ (teclado) y PANTALLA WEB (ui/estacion.html) hacen lo mismo:
        f = averia True   r = averia False
        m = pedir un riego a Central (pide operario y duración; Central valida y lo autoriza)
        s = parar el riego     q = salir
  La pantalla web además puede SOLICITAR un riego a Central (PETICION por Kafka, como un FO).

Mensajes: docs/PROTOCOLO.md
"""

from __future__ import annotations

import glob
import json
import os
import random
import socket
import sys
import threading
import time

import common.sockets_utils
from common.kafka_utils import (
    TOPIC_ORDENES,
    TOPIC_PETICIONES,
    TOPIC_TELEMETRIA,
    consumidor,
    productor,
)
from common.crypto_utils import ORDENES_WS, cifrar, descifrar
from common.web import Registro, esperar_sin_teclado, iniciar_web

REINTENTO = 3   # segundos entre reintentos (Monitor o Kafka caídos)
SIN_HC = 3      # s sin health check del Monitor -> se da el Monitor por perdido
SIN_CENTRAL = 6 # s sin ESTADO_WS de Central (lo publica cada 2 s) -> "Imposible conectar con WM_Central"
# Carpeta donde se guarda el riego en curso (en Docker, un volumen): si el Engine cae a mitad
# de un riego, al volver lee de aquí lo regado y envía el FIN con el volumen real
DATOS_DIR = os.environ.get("DATOS_DIR", "datos")

# ---------------------- Estado global protegido con Lock ----------------------
estado_lock = threading.Lock()
stop_event = threading.Event()   # señal para cortar el hilo de riego al instante

ws_id: str | None = None   # lo manda el Monitor (ID#...)
ubicacion = ""
averia = False      # True -> HC responde KO; si estamos regando, el riego acaba como FUGA
bloqueada = False   # True -> la estación no acepta REGAR
bloqueada_clima = False   # True -> fuera de servicio por alerta climática (PARADA de Central)
token_clima_pendiente: dict | None = None   # sobre que no se pudo abrir: se reintenta al llegar otra clave
regando = False     # True -> hay un hilo de riego vivo
motivo: str | None = None   # motivo con el que acabará el riego actual
riego: dict | None = None   # datos del riego en curso para la pantalla
con_monitor = False
clave: str | None = None   # clave de cifrado de Central; la pasa el Monitor (CLAVE#...)
clave_revocada = False
kafka_ok = False
ultimo_estado_central = 0.0   # time.time() del último ESTADO_WS recibido de Central
_fines_lock = threading.Lock()
monitor_dir = ""
eventos = Registro()
_prod = None


def log(texto, nivel="INFO"):
    print(f"[{ws_id or 'WS-?'}] {texto}", flush=True)
    eventos.add(texto, nivel)


def central_ok() -> bool:
    """Central publica ESTADO_WS cada 2 s: si hace más de SIN_CENTRAL s que no llega, está caída."""
    return time.time() - ultimo_estado_central < SIN_CENTRAL


def _ruta_riego():
    return os.path.join(DATOS_DIR, f"riego_{ws_id}.json")


def _escribir_json(ruta, datos):
    """Escritura atómica: primero a un .tmp y luego se renombra (nunca queda un fichero a medias)."""
    os.makedirs(DATOS_DIR, exist_ok=True)
    tmp = ruta + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(datos, f)
    os.replace(tmp, ruta)


def _fin_pendiente(fin):
    """Guarda un FIN que no se ha podido enviar; enviar_fines_pendientes() lo reintenta."""
    _escribir_json(os.path.join(DATOS_DIR, f"fin_pendiente_{fin['ws_id']}_{int(time.time() * 1000)}.json"), fin)


def recuperar_riego_interrumpido(broker):
    """Al conectar con el Monitor: si hay un riego_<ws>.json es que el Engine se cayó regando.
    Se convierte en un FIN (motivo AVERIA) con lo regado hasta entonces y se envía."""
    ruta = _ruta_riego()
    if os.path.exists(ruta):
        try:
            with open(ruta, encoding="utf-8") as f:
                r = json.load(f)
            _fin_pendiente({"tipo": "FIN", "ws_id": ws_id, "operario": r.get("operario"),
                            "volumen": r.get("volumen", 0.0), "duracion": r.get("segundos", 0.0),
                            "motivo": "AVERIA"})
            log(f"Riego interrumpido recuperado del disco: {r.get('volumen', 0):.3f} L de "
                f"{r.get('operario')}; se envía su FIN", "AVISO")
        except (OSError, ValueError) as exc:
            log(f"No se pudo leer {ruta}: {exc}", "ALERTA")
        os.remove(ruta)
    threading.Thread(target=enviar_fines_pendientes, args=(broker,), daemon=True).start()


def enviar_fines_pendientes(broker):
    """Envía los FIN guardados en disco (Kafka caído o Engine caído). Se reintenta hasta lograrlo."""
    if not _fines_lock.acquire(blocking=False):
        return   # ya hay un hilo haciéndolo
    try:
        while True:
            pendientes = sorted(glob.glob(os.path.join(DATOS_DIR, f"fin_pendiente_{ws_id}_*.json")))
            if not pendientes:
                return
            for ruta in pendientes:
                try:
                    with open(ruta, encoding="utf-8") as f:
                        fin = json.load(f)
                    sobre = _sobre(fin)   # se cifra al enviar: la clave puede haber cambiado
                    if sobre is None:
                        raise RuntimeError("sin clave de Central")
                    productor_engine(broker).send(TOPIC_TELEMETRIA, sobre).get(timeout=10)
                    os.remove(ruta)
                    log(f"FIN pendiente enviado (motivo={fin.get('motivo')}, {fin.get('volumen')} L)", "OK")
                except Exception as exc:  # noqa: BLE001 - Kafka aún caído: se reintenta
                    print(f"[{ws_id}] FIN pendiente sin enviar ({type(exc).__name__}); reintentando", flush=True)
                    time.sleep(5)
                    break
    finally:
        _fines_lock.release()


def _sobre(mensaje):
    """Cifra el mensaje con la clave de Central para enviarlo por Kafka.
    Devuelve None si todavía no hay clave (el Monitor no se ha autenticado en Central)."""
    with estado_lock:
        clave_actual = clave
    if clave_actual is None:
        return None
    return cifrar(clave_actual, mensaje["ws_id"], mensaje)


def productor_engine(broker):
    global _prod
    if _prod is None:
        _prod = productor(broker, max_block_ms=5000)
    return _prod


# ---------------------- Hilo 1: conexión con el Monitor -----------------------
def responder_health_check(sock):
    """Responde cada HC del Monitor con OK o KO según la variable averia.
    El Monitor manda HC cada segundo: si en SIN_HC s no llega ninguno, recibir() lanza
    TimeoutError y se da el Monitor por perdido (aunque el socket no se haya cerrado).
    CLAVE#<clave>: se guarda la clave de cifrado de Central. No se responde: el Monitor
    espera una sola respuesta por cada HC. Si había una orden de clima pendiente (llegó antes
    que la clave), se aplica ahora."""
    global clave, clave_revocada, token_clima_pendiente
    sock.settimeout(SIN_HC)
    while True:
        msg = common.sockets_utils.recibir(sock)
        if not msg:
            return
        if msg == "HC":
            with estado_lock:
                hay_averia = averia
            common.sockets_utils.enviar(sock, "KO" if hay_averia else "OK")
        elif msg == "CLAVE_REVOCADA":
            with estado_lock:
                clave = None
                clave_revocada = True
                token_clima_pendiente = None
            parar_riego("CLAVE_REVOCADA")
            log("Clave revocada: estación fuera de servicio", "AVISO")
        elif msg.startswith("CLAVE#"):
            with estado_lock:
                clave = msg.split("#", 1)[1]   # "CLAVE#abc" -> "abc"
                clave_revocada = False
                pendiente, token_clima_pendiente = token_clima_pendiente, None
                clave_nueva = clave
            log("clave de cifrado recibida del Monitor", "OK")   # la clave no se escribe en el log
            orden = descifrar(clave_nueva, pendiente) if pendiente is not None else None
            if orden is not None and orden.get("tipo") in ORDENES_CLIMA:
                with estado_lock:
                    _aplicar_orden_clima(orden)


def conexion_monitor(ip_monitor, puerto_monitor, broker):
    """Se conecta al Monitor (y se reconecta si se cae) y atiende su health check."""
    global ws_id, ubicacion, con_monitor
    aviso_dado = False
    while True:
        try:
            sock = socket.create_connection((ip_monitor, puerto_monitor), timeout=5)
            sock.settimeout(None)
        except OSError:
            if not aviso_dado:
                log(f"Imposible conectar con el Monitor ({ip_monitor}:{puerto_monitor}); reintentando", "AVISO")
                aviso_dado = True
            time.sleep(REINTENTO)
            continue
        aviso_dado = False
        try:
            mensaje = common.sockets_utils.recibir(sock)
            partes = (mensaje or "").split("#")
            if partes[0] != "ID" or len(partes) < 2:
                raise ValueError(f"se esperaba ID#<ws_id>, llegó {mensaje!r}")
            primera_vez = ws_id is None
            ws_id = partes[1]
            ubicacion = partes[2] if len(partes) > 2 else ""
            con_monitor = True
            log(f"conectado al monitor {ip_monitor}:{puerto_monitor}, broker Kafka={broker}", "OK")
            if primera_vez:
                threading.Thread(target=consumir_ordenes, args=(broker,), daemon=True).start()
                threading.Thread(target=vigilar_central, daemon=True).start()
                recuperar_riego_interrumpido(broker)
            responder_health_check(sock)
        except (OSError, ValueError) as exc:
            if con_monitor:
                log(f"conexión con el monitor perdida ({type(exc).__name__})", "AVISO")
        finally:
            sock.close()
        if con_monitor:
            # Sin Monitor nadie vigila la estación: se corta el riego y no se admiten más
            con_monitor = False
            if parar_riego("MONITOR"):
                log("Monitor perdido durante un riego: el riego termina", "ALERTA")
            log("WS AVERIADA: sin monitor no se admiten riegos (ni manuales). Reintentando", "ALERTA")
        time.sleep(REINTENTO)


# ---------------------- Hilo 2: ciclo de riego --------------------------------
def regar(duracion: int, operario: str, broker: str):
    """Bucle de riego: publica TELEMETRIA cada 1 s y FIN cuando termina."""
    global regando, motivo, riego

    prod = productor_engine(broker)
    volumen = 0.0
    inicio = time.monotonic()
    aviso_sin_clave = False   # el aviso de "sin clave" se da una vez por riego, no cada segundo
    log(f"riego iniciado (duracion={duracion}s operario={operario})", "OK")
    with estado_lock:
        riego = {"caudal": 0.0, "volumen": 0.0, "fo_id": operario, "segundos": 0.0, "duracion": duracion}

    while True:
        transcurrido = time.monotonic() - inicio

        # Comprobar condiciones de fin que no se hayan señalado desde fuera
        with estado_lock:
            if motivo is None:
                if averia:
                    motivo = "FUGA"
                elif transcurrido >= duracion:
                    motivo = "TIEMPO"
            motivo_actual = motivo

        if motivo_actual is not None:
            break

        caudal = random.uniform(15, 25)
        volumen += caudal / 60.0
        telemetria = {
            "tipo": "TELEMETRIA",
            "ws_id": ws_id,
            "caudal": round(caudal, 2),
            "volumen": round(volumen, 3),
            "operario": operario,
        }
        sobre = _sobre(telemetria)
        if sobre is None:
            if not aviso_sin_clave:
                log("sin clave de Central: la TELEMETRIA no se envía", "AVISO")
                aviso_sin_clave = True
        else:
            try:
                prod.send(TOPIC_TELEMETRIA, sobre)
            except Exception as exc:  # noqa: BLE001 - sin Kafka se sigue regando (y se avisa)
                log(f"no se pudo enviar TELEMETRIA: {exc}", "AVISO")
        with estado_lock:
            riego.update(caudal=caudal, volumen=volumen, segundos=transcurrido)
        try:   # lo regado hasta ahora, en disco: si el Engine cae, no se pierde
            _escribir_json(_ruta_riego(), {"ws_id": ws_id, "operario": operario, "duracion": duracion,
                                           "volumen": round(volumen, 3), "segundos": round(transcurrido, 1)})
        except OSError as exc:
            log(f"no se pudo guardar el riego en disco: {exc}", "AVISO")
        print(f"[{ws_id}] caudal={caudal:.2f} L/min volumen={volumen:.3f} L", flush=True)

        # Espera interrumpible: si alguien hace stop_event.set() salimos al momento
        stop_event.wait(1)

    duracion_real = round(time.monotonic() - inicio, 1)
    fin = {
        "tipo": "FIN",
        "ws_id": ws_id,
        "operario": operario,   # Central lo usa para el RESUMEN aunque se haya reiniciado
        "volumen": round(volumen, 3),
        "duracion": duracion_real,
        "motivo": motivo_actual,
    }
    try:
        sobre = _sobre(fin)
        if sobre is None:
            raise RuntimeError("sin clave de Central")
        prod.send(TOPIC_TELEMETRIA, sobre).get(timeout=10)   # .get(): esperar la confirmación
    except Exception as exc:  # noqa: BLE001 - Kafka caído: se guarda y se reintenta después
        log(f"no se pudo enviar el FIN ({type(exc).__name__}); se guarda y se reintenta", "ALERTA")
        _fin_pendiente(fin)
        threading.Thread(target=enviar_fines_pendientes, args=(broker,), daemon=True).start()
    try:
        os.remove(_ruta_riego())   # el riego ya no está "en curso"
    except OSError:
        pass
    nivel = "ALERTA" if motivo_actual in ("FUGA", "BLOQUEO", "MONITOR", "CLAVE_REVOCADA") else "OK"
    log(f"FIN motivo={motivo_actual} volumen={volumen:.3f} L duracion={duracion_real}s", nivel)

    with estado_lock:
        regando = False
        motivo = None
        riego = None
    stop_event.clear()


def iniciar_riego(duracion: int, operario: str, broker: str) -> bool:
    """Lanza el hilo de riego si la estación está libre y no bloqueada."""
    global regando
    with estado_lock:
        if not con_monitor:
            log("orden de riego ignorada: WS averiada (sin monitor)", "AVISO")
            return False
        if clave_revocada:
            log("orden de riego ignorada: clave revocada", "AVISO")
            return False
        if bloqueada or bloqueada_clima:
            causa = " por alerta climática" if bloqueada_clima else ""
            log(f"orden de riego ignorada: estación bloqueada{causa}", "AVISO")
            return False
        if regando:
            log("orden de riego ignorada: ya estamos regando", "AVISO")
            return False
        regando = True
    stop_event.clear()
    threading.Thread(
        target=regar, args=(duracion, operario, broker), daemon=True
    ).start()
    return True


def pedir_riego_a_central(broker: str, fo_id: str, duracion: int):
    """Riego pedido desde la propia estación (menú 'm' o pantalla web): se envía una PETICION a
    Central por Kafka, igual que haría un FO. Central comprueba que el operario existe y que la WS
    está disponible y contesta AUTORIZADO (+ REGAR) o DENEGADO. Lanza ValueError si no se puede."""
    if not ws_id:
        raise ValueError("La estación aún no tiene Id (falta el monitor)")
    if not con_monitor:
        raise ValueError("WS averiada: sin monitor no se admiten riegos")
    if not central_ok():
        raise ValueError("Imposible conectar con WM_Central")
    if not fo_id or not 0 < duracion <= 3600:
        raise ValueError("Operario y duración (1-3600 s) obligatorios")
    sobre = _sobre({"tipo": "PETICION", "fo_id": fo_id, "ws_id": ws_id, "duracion": duracion})
    if sobre is None:
        raise ValueError("Sin clave de WM_Central: el Monitor aún no se ha autenticado")
    try:
        productor_engine(broker).send(TOPIC_PETICIONES, sobre).get(timeout=5)
    except Exception as exc:  # noqa: BLE001
        raise ValueError(f"Kafka no responde ({type(exc).__name__})") from exc
    log(f"PETICION enviada a Central: {fo_id} durante {duracion} s")


def parar_riego(nuevo_motivo="MANUAL") -> bool:
    global motivo
    with estado_lock:
        if regando and motivo is None:
            motivo = nuevo_motivo
            stop_event.set()
            return True
    return False


def poner_averia(valor: bool):
    global averia
    with estado_lock:
        averia = valor
    if valor:
        parar_riego("FUGA")
    log(f"averia={valor}", "ALERTA" if valor else "OK")


# ---------------------- Hilo 3: consumidor de 'ordenes' -----------------------
ORDENES_CLIMA = ("PARADA", "RESTAURAR_CLIMA")   # de Central por alerta de WM_W (siempre cifradas)


def _aplicar_orden_clima(orden):
    """Aplica una orden de clima ya descifrada. Se llama con estado_lock adquirido.
    PARADA no corta el riego en curso: la WS queda fuera de servicio al terminarlo."""
    global bloqueada_clima
    tipo = orden.get("tipo")
    if tipo == "PARADA" and not bloqueada_clima:
        bloqueada_clima = True
        texto = "Alerta climática: fuera de servicio al terminar el riego" if regando else "Fuera de servicio por clima"
        log(texto, "AVISO")
    elif tipo == "RESTAURAR_CLIMA" and bloqueada_clima:
        bloqueada_clima = False
        log("Alerta climática cancelada", "OK")


def procesar_orden(datos, broker):
    global bloqueada, ultimo_estado_central, token_clima_pendiente
    if isinstance(datos, dict) and datos.get("tipo") == "ESTADO_WS":
        ultimo_estado_central = time.time()   # Central está viva
        return
    if not isinstance(datos, dict) or datos.get("ws_id") != ws_id:
        return
    if "data" in datos:   # orden cifrada de Central para esta WS
        with estado_lock:
            clave_actual = clave
        orden = descifrar(clave_actual, datos)
        if orden is None:
            # Sin clave todavía, o Central ya cifró con la clave nueva y aún no ha llegado:
            # se guarda y, si es de clima, se aplica cuando llegue la clave (CLAVE#)
            with estado_lock:
                token_clima_pendiente = datos
            log("orden cifrada sin poder descifrar con la clave actual: se reintenta con la próxima", "AVISO")
            return
        if orden.get("tipo") in ORDENES_CLIMA:
            with estado_lock:
                _aplicar_orden_clima(orden)
            return
        datos = orden
    elif datos.get("tipo") in ORDENES_WS:   # una orden en claro no es de Central: se descarta
        log(f"orden {datos.get('tipo')} sin cifrar descartada", "AVISO")
        return
        return
    tipo = datos.get("tipo")
    if tipo == "REGAR":
        duracion = int(datos.get("duracion", 0))
        operario = str(datos.get("operario", "DESCONOCIDO"))
        if duracion <= 0:
            log("REGAR ignorada: duracion invalida", "AVISO")
            return
        iniciar_riego(duracion, operario, broker)

    elif tipo == "BLOQUEAR":
        with estado_lock:
            bloqueada = True
        parar_riego("BLOQUEO")
        log("BLOQUEAR recibido: fuera de servicio", "AVISO")

    elif tipo == "ACTIVAR":
        with estado_lock:
            bloqueada = False
        log("ACTIVAR recibido", "OK")

    elif tipo == "AUTORIZADO":   # Central autoriza un riego en esta WS (el REGAR llega aparte)
        log(f"Central AUTORIZA el riego de {datos.get('fo_id')} ({datos.get('duracion')} s)", "OK")

    elif tipo == "DENEGADO":     # Central deniega un riego pedido para esta WS
        log(f"Central DENIEGA el riego de {datos.get('fo_id')}: {datos.get('motivo')}", "AVISO")


def consumir_ordenes(broker: str):
    """Consume el topic 'ordenes' y procesa las que vayan dirigidas a este ws_id."""
    global kafka_ok
    while True:
        cons = None
        try:
            cons = consumidor(
                broker,
                TOPIC_ORDENES,
                group_id=f"ws_{ws_id}",
                auto_offset_reset="latest",
                # si un Engine anterior murió sin despedirse, el grupo lo descarta en 6 s
                # (por defecto 45 s: tras reiniciar el Engine no le llegarían órdenes en ese rato)
                session_timeout_ms=6000,
                heartbeat_interval_ms=2000,
            )
            while True:
                lotes = cons.poll(timeout_ms=1000)
                if not kafka_ok and cons.assignment():
                    kafka_ok = True
                    log(f"Kafka conectado ({broker})", "OK")
                for mensajes in lotes.values():
                    for mensaje in mensajes:
                        try:
                            procesar_orden(mensaje.value, broker)
                        except Exception as exc:  # noqa: BLE001
                            log(f"ERROR procesando orden: {exc}", "ALERTA")
        except Exception as exc:  # noqa: BLE001
            if kafka_ok:
                log(f"ERROR Kafka ({broker}): {exc}; reintentando", "ALERTA")
            else:
                print(f"[{ws_id}] Kafka no responde ({exc}); reintentando", flush=True)
            kafka_ok = False
        finally:
            if cons is not None:
                try:
                    cons.close()
                except Exception:  # noqa: BLE001
                    pass
        time.sleep(REINTENTO)


def vigilar_central():
    """Hilo: avisa (una vez) cuando Central deja de responder y cuando vuelve. Con Central caída
    el riego en curso sigue hasta terminar, pero no se pueden pedir riegos nuevos."""
    time.sleep(SIN_CENTRAL + 2)   # margen al arrancar para recibir el primer ESTADO_WS
    estaba_ok = True
    while True:
        ok = central_ok()
        if ok != estaba_ok:
            if ok:
                log("WM_Central vuelve a responder", "OK")
            else:
                log("Imposible conectar con WM_Central: el riego en curso termina y no se aceptan "
                    "riegos nuevos hasta que vuelva", "ALERTA")
            estaba_ok = ok
        time.sleep(1)


# ---------------------- Pantalla web -----------------------------------------
def estado_web():
    with estado_lock:
        if clave_revocada:
            estado = "FUERA_SERVICIO"
        elif averia:
            estado = "FUGA"
        elif bloqueada:
            estado = "FUERA_SERVICIO"
        elif regando:
            estado = "REGANDO"
        elif bloqueada_clima:
            estado = "FUERA_SERVICIO"
        else:
            estado = "DISPONIBLE"
        r = dict(riego) if riego else None
        return {
            "ws_id": ws_id, "ubicacion": ubicacion, "monitor": monitor_dir, "con_monitor": con_monitor,
            "kafka": kafka_ok, "central": central_ok(), "bloqueada": bloqueada, "averia": averia, "estado": estado,
            "alerta_clima": bloqueada_clima,
            "clave_revocada": clave_revocada,
            "riego": r, "eventos": eventos.lista(),
        }


def acciones_web(broker):
    def solicitar(cuerpo):
        try:
            duracion = int(cuerpo.get("duracion") or 0)
        except (TypeError, ValueError):
            duracion = 0
        pedir_riego_a_central(broker, str(cuerpo.get("fo_id") or "").strip(), duracion)
        return {"ok": True, "mensaje": "Solicitud enviada a CENTRAL"}

    def parar(_cuerpo):
        if not parar_riego("MANUAL"):
            raise ValueError("No hay riego en curso")
        log("parando riego (manual)")
        return {"ok": True, "mensaje": "Parando el riego"}

    def fuga(_cuerpo):
        with estado_lock:
            nuevo = not averia
        poner_averia(nuevo)
        return {"ok": True, "mensaje": "Avería simulada" if nuevo else "Avería resuelta"}

    return {"regar": solicitar, "parar": parar, "fuga": fuga}


# ---------------------- Menú (hilo principal) --------------------------------
def menu(broker: str):
    """Menú de teclado en el hilo principal."""
    ayuda = "f=averia  r=reparada  m=pedir riego (a CENTRAL)  s=parar  q=salir"
    print(ayuda)
    while True:
        try:
            opcion = input("> ").strip().lower()
        except EOFError:
            esperar_sin_teclado(f"Engine {ws_id or ''}".strip())
            break
        except KeyboardInterrupt:
            print()
            break

        if opcion == "f":
            poner_averia(True)

        elif opcion == "r":
            poner_averia(False)

        elif opcion == "m":
            fo_id = input("operario (p. ej. FO1): ").strip()
            try:
                duracion = int(input("duracion (segundos): ").strip())
                pedir_riego_a_central(broker, fo_id, duracion)
            except ValueError as exc:
                print(f"No se puede pedir el riego: {exc or 'duración entera > 0'}")

        elif opcion == "s":
            if parar_riego("MANUAL"):
                print(f"[{ws_id}] parando riego...")
            else:
                print(f"[{ws_id}] no hay riego en curso")

        elif opcion == "q":
            print(f"[{ws_id}] saliendo")
            break

        else:
            print(ayuda)


# ---------------------- Arranque ---------------------------------------------
if __name__ == "__main__":
    if len(sys.argv) != 3:
        print("USO: python -m WM_WS.WM_WS_E <ip_broker:puerto> <ip_monitor:puerto>")
        sys.exit(1)

    broker = sys.argv[1]  # cadena completa host:puerto, la pasamos tal cual a Kafka
    try:
        ip_monitor, puerto_texto = sys.argv[2].rsplit(":", 1)
        puerto_monitor = int(puerto_texto)
    except ValueError:
        print("Argumentos incorrectos. Ejemplo: python -m WM_WS.WM_WS_E 127.0.0.1:9092 127.0.0.1:6000")
        sys.exit(1)
    monitor_dir = f"{ip_monitor}:{puerto_monitor}"

    iniciar_web("estacion.html", estado_web, acciones_web(broker), puerto_defecto=8200,
                nombre="Pantalla de la estación")
    threading.Thread(
        target=conexion_monitor, args=(ip_monitor, puerto_monitor, broker), daemon=True
    ).start()

    try:
        menu(broker)
    except KeyboardInterrupt:
        pass
    print(f"[{ws_id or 'Engine'}] Engine detenido")
