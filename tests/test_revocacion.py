import json
import socket
import threading

from API_Central.API_Central import create_app
from WM_Central import WM_Central as central, db
from WM_WS import WM_WS_E as engine
from common.crypto_utils import cifrar
from common.sockets_utils import enviar, recibir
from common.web import iniciar_web


def test_revocar_desde_api_y_reautenticar(monkeypatch, tmp_path):
    monkeypatch.setattr(central, "estaciones", {})
    monkeypatch.setattr(central, "conexiones", {})
    monkeypatch.setenv("CENTRAL_ADMIN_TOKEN", "token-de-ensayo")
    db.registrar_ws("WS1", "Parque", "password-de-ensayo")
    panel = iniciar_web(
        "central.html", lambda: {}, puerto=0,
        acciones_privadas={"revocar-clave": central.accion_revocar_clave},
    )
    app = create_app()
    app.config["CENTRAL_ESTADO_URL"] = f"http://127.0.0.1:{panel.puerto}/api/estado"
    cliente = app.test_client()
    cabeceras = {"Authorization": "Bearer token-de-ensayo"}
    hilos = []
    monitores = []

    def conectar():
        lado_central, monitor = socket.socketpair()
        hilo = threading.Thread(target=central.atender_monitor, args=(lado_central, ("127.0.0.1", 1)), daemon=True)
        hilo.start()
        hilos.append(hilo)
        monitores.append(monitor)
        monitor.settimeout(3)
        return monitor

    try:
        monitor = conectar()
        enviar(monitor, "REG#WS1#Parque#password-de-ensayo")
        respuesta = recibir(monitor)
        assert respuesta.startswith("OK#")
        anterior = respuesta.split("#", 1)[1]
        mensaje = {"ws_id": "WS1", "tipo": "TELEMETRIA"}
        sobre = cifrar(anterior, "WS1", mensaje)
        assert central.abrir_sobre(sobre, "telemetria") == mensaje

        assert cliente.delete("/api/ws/WS1/clave").status_code == 403
        assert cliente.delete("/api/ws/WS1/clave", headers=cabeceras).status_code == 200
        assert recibir(monitor) == "CLAVE_REVOCADA"
        assert recibir(monitor) is None

        ws = cliente.get("/api/ws").json[0]
        assert ws["clave_revocada"] and not ws["token_activo"] and ws["estado"] == "FUERA_SERVICIO"
        assert central.abrir_sobre(sobre, "telemetria") is None
        assert not central.procesar_peticion({"tipo": "PETICION", "ws_id": "WS1", "fo_id": "FO1", "duracion": 15})

        nuevo_monitor = conectar()
        enviar(nuevo_monitor, "REG#WS1#Parque#password-de-ensayo")
        assert recibir(nuevo_monitor) == "ERROR#CLAVE_REVOCADA"
        enviar(nuevo_monitor, "REAUTENTICAR#WS1#Parque#password-de-ensayo")
        respuesta = recibir(nuevo_monitor)
        assert respuesta.startswith("OK#")
        nueva = respuesta.split("#", 1)[1]
        assert nueva != anterior
        assert central.abrir_sobre(sobre, "telemetria") is None
        assert central.abrir_sobre(cifrar(nueva, "WS1", mensaje), "telemetria") == mensaje
        assert cliente.get("/api/ws").json[0]["estado"] == "DISPONIBLE"

        eventos = cliente.get("/api/auditoria").json
        assert {"AUTH_OK", "AUTH_KO", "CLAVE_REVOCADA", "MSG_DESCIFRADO_KO", "RIEGO_DENEGADO"} <= {
            evento["accion"] for evento in eventos
        }
        log = (tmp_path / "auditoria.log").read_text(encoding="utf-8")
        assert anterior not in log and nueva not in log and "password-de-ensayo" not in log
        assert all(json.loads(linea)["fecha"] for linea in log.splitlines())
    finally:
        for monitor in monitores:
            monitor.close()
        for hilo in hilos:
            hilo.join(timeout=3)
        panel.shutdown()
        panel.server_close()


def test_revocacion_llega_al_engine(monkeypatch):
    monkeypatch.setattr(engine, "clave", "anterior")
    monkeypatch.setattr(engine, "clave_revocada", False)
    monkeypatch.setattr(engine, "regando", True)
    monkeypatch.setattr(engine, "motivo", None)
    monkeypatch.setattr(engine, "stop_event", threading.Event())
    lado_engine, monitor = socket.socketpair()
    with lado_engine, monitor:
        hilo = threading.Thread(target=engine.responder_health_check, args=(lado_engine,), daemon=True)
        hilo.start()
        monitor.settimeout(2)
        enviar(monitor, "CLAVE_REVOCADA")
        enviar(monitor, "HC")
        assert recibir(monitor) == "OK"
        assert engine.clave is None and engine.clave_revocada
        assert engine.stop_event.is_set() and engine.motivo == "CLAVE_REVOCADA"
        enviar(monitor, "CLAVE#nueva")
        enviar(monitor, "HC")
        assert recibir(monitor) == "OK"
        assert engine.clave == "nueva" and not engine.clave_revocada
        monitor.shutdown(socket.SHUT_WR)
        hilo.join(timeout=2)
