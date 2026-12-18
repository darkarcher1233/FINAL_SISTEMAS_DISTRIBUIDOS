import socket
import threading

import pytest

from WM_Central import WM_Central as central, db
from common.sockets_utils import enviar, recibir


@pytest.fixture
def central_vacia(monkeypatch):
    monkeypatch.setattr(central, "estaciones", {})
    monkeypatch.setattr(central, "conexiones", {})
    monkeypatch.setattr(central, "presencia_fo", {})


def conectar_monitor():
    lado_central, monitor = socket.socketpair()
    threading.Thread(target=central.atender_monitor, args=(lado_central, ("127.0.0.1", 1)), daemon=True).start()
    monitor.settimeout(3)
    return monitor


def test_eliminar_ws_conectada_la_quita_y_ya_no_puede_entrar(central_vacia):
    db.registrar_ws("WS1", "Parque", "password-de-ensayo")
    monitor = conectar_monitor()
    enviar(monitor, "REG#WS1#Parque#password-de-ensayo")
    assert recibir(monitor).startswith("OK#")

    assert central.eliminar_ws("WS1") is None
    assert recibir(monitor) is None   # Central le cierra el socket
    assert "WS1" not in central.estaciones and "WS1" not in central.conexiones
    assert db.get_ws("WS1") is None
    assert [e["ws_id"] for e in central._mensaje_estado_ws()["estaciones"]] == []

    nuevo = conectar_monitor()
    enviar(nuevo, "REG#WS1#Parque#password-de-ensayo")
    assert recibir(nuevo) == "ERROR#NO_REGISTRADA"


def test_no_se_elimina_una_ws_que_esta_regando(central_vacia):
    central.estaciones["WS2"] = central._nueva_ws("Parque", central.REGANDO)
    assert "regando" in central.eliminar_ws("WS2")
    assert "WS2" in central.estaciones
    assert central.eliminar_ws("WS9") == "WS9 no existe"


def test_eliminar_operario_no_vuelve_a_aparecer(central_vacia):
    assert ("fo1", "Operario 1") in db.get_operarios()
    central.presencia_fo["fo1"] = 1.0
    assert central.eliminar_operario("FO1") is None
    db.crear_tablas()   # antes volvía a sembrar fo1..fo4 en cada llamada
    assert "fo1" not in [i for i, _ in db.get_operarios()]
    assert "fo1" not in central.presencia_fo
    assert not db.operario_existe("fo1")
    assert central.eliminar_operario("FO1") == "FO1 no existe"


def test_no_se_elimina_un_operario_con_riego_en_curso(central_vacia):
    ws = central._nueva_ws("Parque", central.REGANDO)
    ws["operario"] = "FO2"
    central.estaciones["WS1"] = ws
    assert "riego en curso" in central.eliminar_operario("fo2")
    assert db.operario_existe("fo2")


def test_acciones_del_panel(central_vacia):
    assert central.accion_baja_operario({"id": "fo3"})["ok"]
    with pytest.raises(ValueError):
        central.accion_baja_operario({"id": "fo3"})
    with pytest.raises(ValueError):
        central.accion_baja_ws({"id": ""})
