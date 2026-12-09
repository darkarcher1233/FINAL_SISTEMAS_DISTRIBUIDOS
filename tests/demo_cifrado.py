"""Demo de la tarea 3 (cifrado Central <-> WS) con el sistema real y Kafka.

No empieza por 'test_' aposta: pytest no debe recogerlo (necesita Kafka y tarda ~35 s).

Qué hace (todo con una BD temporal: water.db no se toca):
  1. Arranca WM_Central, WM_Registry, WM_WS_M y WM_WS_E de una estación WSDEMO.
  2. Registra WSDEMO en Registry; el Monitor entra en Central y pasa la clave al Engine.
  3. Un FO pide un riego de 4 s (en claro, como cualquier FO).
  4. Ataque: mete en Kafka una TELEMETRIA y un BLOQUEAR falsos sin cifrar.
  5. Enseña lo que hay en los topics y lo que dicen Central y el Engine.

USO (Kafka en localhost:9092, p. ej. docker compose up -d):
    python -m tests.demo_cifrado
"""

import json
import os
import subprocess
import sys
import tempfile
import threading
import time

TMP = tempfile.mkdtemp(prefix="demo_cifrado_")
os.environ.update(WATER_DB=os.path.join(TMP, "water.db"), REGISTRY="localhost:8443",
                  DATOS_DIR=os.path.join(TMP, "datos"), PYTHONUNBUFFERED="1")

from common.kafka_utils import consumidor, crear_topics, productor  # noqa: E402
from WM_Central import db  # noqa: E402
from WM_WS import monitor_registry  # noqa: E402

BROKER = "localhost:9092"
WS = "WSDEMO"
procesos = []
espia = {"telemetria": [], "ordenes": []}


def lanzar(nombre, args, web=None):
    env = dict(os.environ)
    if web:
        env["WEB_PORT"] = str(web)
    log = open(os.path.join(TMP, nombre + ".log"), "w", encoding="utf-8")
    procesos.append(subprocess.Popen([sys.executable, "-m"] + args, stdin=subprocess.DEVNULL,
                                     stdout=log, stderr=subprocess.STDOUT, env=env))


def espiar(topic):
    for mensaje in consumidor(BROKER, topic, group_id=None, auto_offset_reset="latest"):
        espia[topic].append(mensaje.value)


def lineas(nombre, claves):
    with open(os.path.join(TMP, nombre + ".log"), encoding="utf-8", errors="replace") as f:
        return [l.rstrip() for l in f if any(c in l for c in claves)]


def main():
    crear_topics(BROKER)
    db.crear_tablas()
    db.guardar_operario("fo1", "Demo")
    for topic in espia:
        threading.Thread(target=espiar, args=(topic,), daemon=True).start()
    try:
        lanzar("central", ["WM_Central.WM_Central", "5050", BROKER])
        lanzar("registry", ["WM_Registry.WM_Registry", "8443"])
        time.sleep(5)
        monitor_registry.registrarse(WS, "Alicante")
        print(f"1. {WS} registrada en Registry")
        lanzar("monitor", ["WM_WS.WM_WS_M", "6000", "localhost:5050", WS, "Alicante"], 8100)
        lanzar("engine", ["WM_WS.WM_WS_E", BROKER, "localhost:6000"], 8200)
        time.sleep(12)
        prod = productor(BROKER)
        prod.send("peticiones", {"tipo": "PETICION", "fo_id": "fo1", "ws_id": WS, "duracion": 4}).get(timeout=10)
        print("2. FO pide un riego de 4 s")
        time.sleep(10)
        prod.send("telemetria", {"tipo": "TELEMETRIA", "ws_id": WS, "caudal": 999, "volumen": 999,
                                 "operario": "x"}).get(timeout=10)
        prod.send("ordenes", {"tipo": "BLOQUEAR", "ws_id": WS}).get(timeout=10)
        print("3. Ataque: TELEMETRIA y BLOQUEAR falsos, sin cifrar")
        time.sleep(5)
    finally:
        for proceso in procesos:
            proceso.kill()
        try:
            os.remove(monitor_registry.ruta_credenciales(WS))
        except OSError:
            pass

    print("\n=== Kafka 'telemetria' ===")
    for valor in espia["telemetria"]:
        print("  ", json.dumps(valor)[:110])
    print("\n=== Kafka 'ordenes' (sin ESTADO_WS) ===")
    for valor in espia["ordenes"]:
        if valor.get("tipo") != "ESTADO_WS":
            print("  ", json.dumps(valor)[:110])
    print("\n=== Central ===")
    for linea in lineas("central", ("AUTORIZADA", "FIN:", "descartad")):
        print("  ", linea)
    print("\n=== Engine ===")
    for linea in lineas("engine", ("clave", "riego iniciado", "FIN ", "descartad")):
        print("  ", linea)
    print(f"\nLogs completos en {TMP}")


if __name__ == "__main__":
    main()
