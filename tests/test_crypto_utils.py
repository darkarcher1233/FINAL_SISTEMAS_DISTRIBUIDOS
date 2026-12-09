from cryptography.fernet import Fernet

from common.crypto_utils import cifrar, descifrar

CLAVE = Fernet.generate_key().decode()
MENSAJE = {"tipo": "TELEMETRIA", "ws_id": "WS1", "caudal": 18.4, "operario": "fo1"}


def test_cifrar_y_descifrar_devuelve_lo_mismo():
    sobre = cifrar(CLAVE, "WS1", MENSAJE)
    assert sobre["ws_id"] == "WS1"
    assert "caudal" not in sobre["data"]          # el contenido no se ve en claro
    assert descifrar(CLAVE, sobre) == MENSAJE


def test_otra_clave_no_descifra():
    sobre = cifrar(CLAVE, "WS1", MENSAJE)
    assert descifrar(Fernet.generate_key().decode(), sobre) is None


def test_token_modificado_se_rechaza():
    sobre = cifrar(CLAVE, "WS1", MENSAJE)
    data = sobre["data"]
    medio = len(data) // 2
    sobre["data"] = data[:medio] + ("A" if data[medio] != "A" else "B") + data[medio + 1:]
    assert descifrar(CLAVE, sobre) is None


def test_ws_id_de_fuera_distinto_se_rechaza():
    sobre = cifrar(CLAVE, "WS1", MENSAJE)
    sobre["ws_id"] = "WS2"                         # WS1 intentando hacerse pasar por WS2
    assert descifrar(CLAVE, sobre) is None


def test_sin_clave_o_sobre_mal_formado():
    sobre = cifrar(CLAVE, "WS1", MENSAJE)
    assert descifrar(None, sobre) is None
    assert descifrar("clave-mala", sobre) is None
    assert descifrar(CLAVE, {"ws_id": "WS1"}) is None
    assert descifrar(CLAVE, MENSAJE) is None       # mensaje en claro, sin sobre
    assert descifrar(CLAVE, "texto") is None
