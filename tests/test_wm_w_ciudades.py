import json
import sys
import threading
from types import SimpleNamespace
from pathlib import Path
from queue import Queue
from urllib.error import HTTPError
from urllib.request import Request, urlopen

import pytest

from API_Central.API_Central import create_app
from WM_Central import db
from WM_W import WM_W as w


def test_menu_muestra_cambia_y_anade_ciudades(tmp_path, monkeypatch, capsys):
    ruta = tmp_path / "ciudades.json"
    ruta.write_text('{"WS1": "Alicante,ES", "WS2": "Madrid,ES"}', encoding="utf-8")
    config = w.Ciudades(ruta)
    cambio = threading.Event()
    entradas = iter(("1", "2", "WS1", " Oymyakon,RU ", "3", "WS3", "Berlín,DE",
                     "3", "WS1", "Otro", "2", "WS4", "Otro", "2", "WS2", "  ", "0"))
    monkeypatch.setattr("builtins.input", lambda _: next(entradas))

    w.menu(config, cambio)

    salida = capsys.readouterr()
    assert "WS1: Alicante,ES" in salida.out
    assert "WS3: Berlín,DE guardada." in salida.out
    assert "WS1 ya está configurada" in salida.err
    assert "WS4 no está configurada" in salida.err
    assert "La estación y la ciudad son obligatorias" in salida.err
    assert cambio.is_set()
    assert json.loads(ruta.read_text(encoding="utf-8")) == {
        "WS1": "Oymyakon,RU", "WS2": "Madrid,ES", "WS3": "Berlín,DE",
    }


def test_config_recarga_ediciones_y_conserva_json_si_falla_el_guardado(tmp_path, monkeypatch):
    carpeta = tmp_path / "wm_w"
    carpeta.mkdir()
    ruta = carpeta / "ciudades.json"
    config = w.Ciudades(ruta)
    ruta.write_text('{"WS1": "Alicante,ES"}', encoding="utf-8")
    assert config.ver() == {"WS1": "Alicante,ES"}
    editado = '{"WS1": "Madrid,ES", "WS2": "Lugo,ES"}'
    ruta.write_text(editado, encoding="utf-8")

    def sin_permiso(self, destino):
        raise PermissionError("sin permiso")

    with monkeypatch.context() as m:
        m.setattr(Path, "replace", sin_permiso)
        with pytest.raises(PermissionError):
            config.guardar("WS1", "Oymyakon,RU", nueva=False)
    assert ruta.read_text(encoding="utf-8") == editado
    assert list(carpeta.iterdir()) == [ruta]

    config.guardar("WS1", "Oymyakon,RU", nueva=False)
    assert config.ver() == {"WS1": "Oymyakon,RU", "WS2": "Lugo,ES"}


def test_panel_guarda_solo_cambios_validos(tmp_path):
    ruta = tmp_path / "ciudades.json"
    ruta.write_text('{"WS1": "Alicante,ES"}', encoding="utf-8")
    config = w.Ciudades(ruta)
    cambio = threading.Event()
    servidor = w.iniciar_web(
        "meteorologia.html", lambda: {},
        acciones={"cambiar-ciudad": lambda cuerpo: w.cambiar_ciudad_web(config, cambio, cuerpo)},
        puerto=0, solo_post_json=True,
    )
    url = f"http://127.0.0.1:{servidor.puerto}/api/cambiar-ciudad"

    def enviar(estacion, ciudad, tipo="application/json"):
        cuerpo = json.dumps({"estacion": estacion, "ciudad": ciudad}).encode()
        return urlopen(Request(url, data=cuerpo, headers={"Content-Type": tipo}), timeout=2)

    try:
        for estacion, ciudad, tipo, codigo in (
            ("WS1", "Oymyakon,RU", "text/plain", 415),
            ("WS1", " ", "application/json", 400),
            ("WS2", "Oymyakon,RU", "application/json", 400),
        ):
            with pytest.raises(HTTPError) as error:
                enviar(estacion, ciudad, tipo)
            assert error.value.code == codigo
            error.value.close()
        assert not cambio.is_set()
        assert config.ver() == {"WS1": "Alicante,ES"}
        with enviar("WS1", " Oymyakon,RU ") as respuesta:
            assert json.load(respuesta)["ok"]
        assert cambio.is_set()
        assert json.loads(ruta.read_text(encoding="utf-8")) == {"WS1": "Oymyakon,RU"}
    finally:
        servidor.shutdown()
        servidor.server_close()


def test_cambio_en_menu_notifica_alerta_y_cancelacion_sin_esperar_otro_ciclo(tmp_path, monkeypatch):
    ruta = tmp_path / "ciudades.json"
    ruta.write_text('{"WS1": "Alicante,ES"}', encoding="utf-8")
    db.guardar_estacion("WS1", "Parque Norte")
    api = create_app()
    lecturas = Queue()
    alertas = Queue()
    monkeypatch.setattr(sys, "argv", ["wm_w", "--ciudades", str(ruta)])
    monkeypatch.setattr(w, "cargar_clave", lambda: "clave-de-prueba")
    servidor = SimpleNamespace(shutdown=lambda: None, server_close=lambda: None)
    monkeypatch.setattr(w, "iniciar_web", lambda *args, **kwargs: servidor)
    # Una pausa larga permite comprobar que la consulta se adelanta por el menú.
    monkeypatch.setattr(w, "INTERVALO", 60)

    def consultar_tiempo(ciudad, clave):
        assert threading.current_thread() is not threading.main_thread()
        return (-35, "Clear") if ciudad == "Oymyakon,RU" else (20, "Clear")

    def consultar_api(url, recurso, lectura=None):
        cliente = api.test_client()
        respuesta = cliente.get(recurso) if lectura is None else cliente.put(recurso, json=lectura)
        assert respuesta.status_code == 200
        if recurso == "/api/clima/WS1":
            alertas.put(respuesta.json["alerta_clima"])
        if recurso == "/api/lectura-clima/WS1":
            lecturas.put(lectura["ciudad"])
        return respuesta.json

    def entradas():
        assert lecturas.get(timeout=4) == "Alicante,ES"
        yield from ("2", "WS1", "Oymyakon,RU")
        assert lecturas.get(timeout=4) == "Oymyakon,RU"
        assert alertas.get(timeout=4) is True
        yield from ("2", "WS1", "Alicante,ES")
        assert lecturas.get(timeout=4) == "Alicante,ES"
        assert alertas.get(timeout=4) is False
        yield "0"

    opciones = entradas()

    def input_menu(prompt):
        assert threading.current_thread() is threading.main_thread()
        return next(opciones)

    monkeypatch.setattr(w, "consultar_tiempo", consultar_tiempo)
    monkeypatch.setattr(w, "consultar_api", consultar_api)
    monkeypatch.setattr("builtins.input", input_menu)
    assert w.main() == 0
    assert db.get_lecturas_clima()["WS1"]["ciudad"] == "Alicante,ES"
