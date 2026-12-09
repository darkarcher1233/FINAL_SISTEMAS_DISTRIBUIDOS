import socket
import threading

from API_Central.API_Central import create_app
from WM_Central import WM_Central as central, db
from WM_WS import WM_WS_E as engine
from common.cifrado import cifrar, descifrar
from common.sockets_utils import enviar, recibir


class Productor:
    def __init__(self):
        self.mensajes = []

    def send(self, topic, mensaje):
        self.mensajes.append(mensaje)
        return self

    def get(self, timeout=None):
        pass

    def flush(self):
        pass


def avisar_clima(api, alerta):
    respuesta = api.put("/api/clima/WS-CLIMA", json={
        "ciudad": "Ciudad fría" if alerta else "Ciudad cálida",
        "temp": -5 if alerta else 20,
        "lluvia": False,
        "alerta": alerta,
    })
    assert respuesta.status_code == 200


def preparar_estacion(monkeypatch):
    monkeypatch.setattr(central, "estaciones", {})
    monkeypatch.setattr(central, "conexiones", {})
    db.registrar_ws("WS-CLIMA", "Parque", "password-prueba")
    monitor = object()
    error, clave = central.autenticar_ws(monitor, "WS-CLIMA", "Parque", "password-prueba")
    assert error is None
    return create_app().test_client(), monitor, clave


def test_alerta_durante_riego_preserva_fin_y_restaura(monkeypatch):
    api, _, clave = preparar_estacion(monkeypatch)
    prod = Productor()
    ws = central.estaciones["WS-CLIMA"]
    peticion = {"tipo": "PETICION", "ws_id": "WS-CLIMA", "fo_id": "FO1", "duracion": 12}
    assert central.procesar_peticion(peticion, prod)

    avisar_clima(api, True)
    assert not central.procesar_peticion(peticion, prod)
    assert "alerta climática" in prod.mensajes[-1]["motivo"]
    central.sincronizar_clima(prod)
    orden = prod.mensajes[-1]
    assert set(orden) == {"ws_id", "data"}
    assert descifrar(orden["data"], clave) == {"ws_id": "WS-CLIMA", "tipo": "PARADA"}
    assert ws["estado"] == central.REGANDO

    central.procesar_telemetria(
        {"tipo": "FIN", "ws_id": "WS-CLIMA", "operario": "FO1", "motivo": "TIEMPO", "volumen": 3.5}, prod
    )
    assert prod.mensajes[-1]["motivo"] == "TIEMPO"
    assert ws["estado"] == central.FUERA_SERVICIO

    avisar_clima(api, False)
    central.sincronizar_clima(prod)
    assert descifrar(prod.mensajes[-1]["data"], clave)["tipo"] == "RESTAURAR_CLIMA"
    assert ws["estado"] == central.DISPONIBLE
    assert central.procesar_peticion(peticion, prod)


def test_clima_no_restaura_bloqueo_manual_ni_desconexion(monkeypatch):
    api, monitor, _ = preparar_estacion(monkeypatch)
    ws = central.estaciones["WS-CLIMA"]
    avisar_clima(api, True)
    central.sincronizar_clima(None)
    assert ws["estado"] == central.FUERA_SERVICIO
    assert central.bloquear_estacion("WS-CLIMA")
    avisar_clima(api, False)
    central.sincronizar_clima(None)
    assert ws["estado"] == central.FUERA_SERVICIO
    assert central.activar_estacion("WS-CLIMA")
    assert ws["estado"] == central.DISPONIBLE

    avisar_clima(api, True)
    central.cambiar_estado("WS-CLIMA", central.FUGA)
    central.sincronizar_clima(None)
    assert ws["estado"] == central.FUGA
    central.cambiar_estado("WS-CLIMA", central.DISPONIBLE)
    assert ws["estado"] == central.FUERA_SERVICIO

    central.desconectar_ws(monitor, "WS-CLIMA")
    avisar_clima(api, False)
    central.sincronizar_clima(None)
    assert ws["estado"] == central.DESCONECTADA


def test_engine_aplica_parada_cifrada_sin_interrumpir_riego(monkeypatch):
    _, _, clave = preparar_estacion(monkeypatch)
    monkeypatch.setattr(engine, "ws_id", "WS-CLIMA")
    monkeypatch.setattr(engine, "clave", None)
    monkeypatch.setattr(engine, "token_clima_pendiente", None)
    monkeypatch.setattr(engine, "bloqueada_clima", False)
    monkeypatch.setattr(engine, "regando", True)
    monkeypatch.setattr(engine, "con_monitor", True)
    monkeypatch.setattr(engine, "stop_event", threading.Event())
    engine.procesar_orden({"ws_id": "WS-CLIMA", "tipo": "PARADA"}, "")
    assert not engine.bloqueada_clima

    token = cifrar({"ws_id": "WS-CLIMA", "tipo": "PARADA"}, clave)
    engine.procesar_orden({"ws_id": "WS-CLIMA", "data": token}, "")
    lado_engine, lado_monitor = socket.socketpair()
    with lado_engine, lado_monitor:
        hilo = threading.Thread(target=engine.responder_health_check, args=(lado_engine,), daemon=True)
        hilo.start()
        lado_monitor.settimeout(2)
        enviar(lado_monitor, f"CLAVE#{clave}")   # el Monitor pasa la clave (sin respuesta)
        enviar(lado_monitor, "HC")
        assert recibir(lado_monitor) == "OK"
        lado_monitor.shutdown(socket.SHUT_WR)
        hilo.join(timeout=2)

    assert engine.estado_web()["estado"] == "REGANDO"
    assert engine.bloqueada_clima
    assert not engine.stop_event.is_set()
    engine.regando = False
    assert engine.estado_web()["estado"] == "FUERA_SERVICIO"
    assert not engine.iniciar_riego(10, "FO1", "")

    token = cifrar({"ws_id": "WS-CLIMA", "tipo": "RESTAURAR_CLIMA"}, clave)
    engine.procesar_orden({"ws_id": "WS-CLIMA", "data": token}, "")
    assert engine.estado_web()["estado"] == "DISPONIBLE"
