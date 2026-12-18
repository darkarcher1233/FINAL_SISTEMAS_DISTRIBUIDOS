import json

import pytest

from common import kafka_utils
from common.kafka_utils import (
    TOPIC_ORDENES,
    TOPIC_PETICIONES,
    TOPIC_TELEMETRIA,
    consumidor,
    productor,
)


def test_topic_constants_are_defined():
    assert TOPIC_PETICIONES == "peticiones"
    assert TOPIC_ORDENES == "ordenes"
    assert TOPIC_TELEMETRIA == "telemetria"


def test_kafka_helpers_return_lazy_objects_when_broker_is_given():
    prod = productor("localhost:9092")
    cons = consumidor("localhost:9092", TOPIC_ORDENES, group_id="test-group")

    assert prod is not None
    assert cons is not None
    assert hasattr(prod, "send")
    assert hasattr(cons, "poll")
    assert hasattr(cons, "subscribe")


def test_json_roundtrip_for_message_payload():
    payload = {"tipo": "TELEMETRIA", "ws_id": 1, "valor": 22.5}
    raw = json.dumps(payload).encode("utf-8")
    restored = json.loads(raw.decode("utf-8"))
    assert restored == payload


def test_sin_kafka_protocolo_no_hay_ssl(monkeypatch):
    monkeypatch.delenv("KAFKA_PROTOCOLO", raising=False)
    assert kafka_utils.opciones_ssl() == {}
    monkeypatch.setenv("KAFKA_PROTOCOLO", "PLAINTEXT")
    assert kafka_utils.opciones_ssl() == {}


def test_kafka_protocolo_ssl_usa_el_certificado_del_registry(monkeypatch, tmp_path):
    cert = tmp_path / "cert.pem"
    cert.write_text("certificado de prueba")
    monkeypatch.setattr(kafka_utils, "CERT_KAFKA", str(cert))
    monkeypatch.setenv("KAFKA_PROTOCOLO", "ssl")
    assert kafka_utils.opciones_ssl() == {"security_protocol": "SSL", "ssl_cafile": str(cert)}


def test_kafka_protocolo_ssl_sin_certificado_avisa(monkeypatch, tmp_path):
    monkeypatch.setattr(kafka_utils, "CERT_KAFKA", str(tmp_path / "no_existe.pem"))
    monkeypatch.setenv("KAFKA_PROTOCOLO", "SSL")
    with pytest.raises(FileNotFoundError):
        kafka_utils.opciones_ssl()
