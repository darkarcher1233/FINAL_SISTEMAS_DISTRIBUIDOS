"""Utilidades comunes para producir y consumir mensajes de Kafka.

Este módulo centraliza los topics del proyecto y ofrece un adaptador simple para
serializar mensajes Python en JSON y deserializarlos al leerlos desde Kafka.
"""

from __future__ import annotations

import json
import os
from typing import Any

from kafka import KafkaConsumer, KafkaProducer

TOPIC_PETICIONES = "peticiones"   # WM_FO      -> WM_Central
TOPIC_ORDENES = "ordenes"         # WM_Central -> WM_WS_E y WM_FO
TOPIC_TELEMETRIA = "telemetria"    # WM_WS_E    -> WM_Central

# Kafka con SSL (extra opcional del enunciado): KAFKA_PROTOCOLO=SSL cifra la conexión con el
# broker. El broker usa el mismo certificado autofirmado que WM_Registry (con la IP de la EC2),
# así que el cliente solo se fía de WM_Registry/cert.pem. Sin la variable: PLAINTEXT, como antes.
_RAIZ = os.environ.get("WM_CONFIG_DIR") or os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
CERT_KAFKA = os.path.join(_RAIZ, "WM_Registry", "cert.pem")


def opciones_ssl() -> dict[str, Any]:
    """Opciones de kafka-python para conectar por SSL, o {} si KAFKA_PROTOCOLO no es SSL."""
    if os.environ.get("KAFKA_PROTOCOLO", "").strip().upper() != "SSL":
        return {}
    if not os.path.isfile(CERT_KAFKA):
        raise FileNotFoundError(f"KAFKA_PROTOCOLO=SSL pero falta el certificado {CERT_KAFKA}")
    # ssl_check_hostname (por defecto True) comprueba que el certificado es de la IP del broker
    return {"security_protocol": "SSL", "ssl_cafile": CERT_KAFKA}


class _LazyKafkaProducer:
    """Wrapper que evita conectar a Kafka hasta el primer uso real."""

    def __init__(self, broker: str, **kwargs):
        self._broker = broker
        self._kwargs = kwargs
        self._producer: KafkaProducer | None = None

    def _get_producer(self) -> KafkaProducer:
        if self._producer is None:
            opciones = {
                "bootstrap_servers": self._broker,
                "value_serializer": _serializar_json,
                "api_version": (2, 8, 0),
            }
            opciones.update(opciones_ssl())
            opciones.update(self._kwargs)
            self._producer = KafkaProducer(**opciones)
        return self._producer

    def __getattr__(self, name: str):
        return getattr(self._get_producer(), name)

    def send(self, topic: str, value: Any = None, *args, **kwargs):
        return self._get_producer().send(topic, value=value, *args, **kwargs)

    def flush(self, timeout=None):
        if self._producer is not None:
            self._producer.flush(timeout=timeout)

    def close(self):
        if self._producer is not None:
            self._producer.close()


class _LazyKafkaConsumer:
    """Wrapper que retrasa la conexión a Kafka hasta que se necesite consumir."""

    def __init__(self, broker: str, topic: str, group_id: str | None = None, **kwargs):
        self._broker = broker
        self._topic = topic
        self._group_id = group_id
        self._kwargs = kwargs
        self._consumer: KafkaConsumer | None = None

    def _get_consumer(self) -> KafkaConsumer:
        if self._consumer is None:
            # Valores por defecto que el usuario puede sobrescribir vía **kwargs
            opciones = {
                "bootstrap_servers": self._broker,
                "group_id": self._group_id,
                "value_deserializer": _deserializar_json,
                "auto_offset_reset": "earliest",
                "enable_auto_commit": True,
            }
            opciones.update(opciones_ssl())
            opciones.update(self._kwargs)
            self._consumer = KafkaConsumer(self._topic, **opciones)
        return self._consumer

    def __getattr__(self, name: str):
        return getattr(self._get_consumer(), name)

    def __iter__(self):
        return iter(self._get_consumer())

    def poll(self, *args, **kwargs):
        return self._get_consumer().poll(*args, **kwargs)

    def subscribe(self, *args, **kwargs):
        return self._get_consumer().subscribe(*args, **kwargs)

    def close(self):
        if self._consumer is not None:
            self._consumer.close()


def _serializar_json(mensaje: dict[str, Any] | None) -> bytes:
    """Serializa un diccionario a JSON para enviarlo por Kafka."""
    if mensaje is None:
        return b""
    if not isinstance(mensaje, dict):
        raise TypeError("El mensaje debe ser un dict")
    return json.dumps(mensaje, ensure_ascii=False).encode("utf-8")


def _deserializar_json(mensaje: bytes | bytearray | str | None) -> dict[str, Any]:
    """Deserializa un JSON recibido por Kafka en un diccionario."""
    if mensaje is None:
        return {}
    if isinstance(mensaje, (bytes, bytearray)):
        mensaje = bytes(mensaje).decode("utf-8")
    if isinstance(mensaje, str):
        if not mensaje.strip():
            return {}
        return json.loads(mensaje)
    return mensaje


def productor(broker: str, **kwargs) -> _LazyKafkaProducer:
    """Crea un productor Kafka que serializa dict -> JSON."""
    return _LazyKafkaProducer(broker, **kwargs)


def consumidor(broker: str, topic: str, group_id: str | None = None, **kwargs) -> _LazyKafkaConsumer:
    """Crea un consumidor Kafka que deserializa JSON -> dict.

    Cada proceso puede usar un group_id distinto para leer el mismo topic
    'ordenes' sin perder mensajes relevantes para su ws_id o fo_id.
    """
    return _LazyKafkaConsumer(broker, topic, group_id=group_id, **kwargs)


TOPICS = (TOPIC_PETICIONES, TOPIC_ORDENES, TOPIC_TELEMETRIA)


def crear_topics(broker: str, topics=TOPICS) -> list[str]:
    """Crea en Kafka los topics que falten (1 partición, réplica 1: un solo broker).

    Devuelve la lista de topics creados ([] si ya existían todos).
    Lanza una excepción si Kafka no responde: quien la llama lo reintenta.
    """
    from kafka.admin import KafkaAdminClient, NewTopic
    from kafka.errors import TopicAlreadyExistsError

    admin = KafkaAdminClient(bootstrap_servers=broker, request_timeout_ms=5000, **opciones_ssl())
    try:
        existentes = set(admin.list_topics())
        faltan = [t for t in topics if t not in existentes]
        creados = []
        for topic in faltan:   # de uno en uno: si otro lo crea a la vez, no estropea los demás
            try:
                admin.create_topics([NewTopic(topic, num_partitions=1, replication_factor=1)])
                creados.append(topic)
            except TopicAlreadyExistsError:
                pass   # lo creó otro proceso (o Kafka al suscribirse un consumidor): ya está
        return creados
    finally:
        admin.close()


__all__ = [
    "TOPICS",
    "opciones_ssl",
    "crear_topics",
    "TOPIC_PETICIONES",
    "TOPIC_ORDENES",
    "TOPIC_TELEMETRIA",
    "productor",
    "consumidor",
]

