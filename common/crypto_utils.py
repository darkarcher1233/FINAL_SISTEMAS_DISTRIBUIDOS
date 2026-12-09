"""
crypto_utils.py: cifrado simétrico de los mensajes de Kafka entre WM_Central y WM_WS_E
Responsable: Vlad · Release 2 · Tarea 3
Lo usan: WM_Central (cifra órdenes, descifra telemetría y peticiones) y WM_WS_E (al revés)

QUÉ TIENE
  - cifrar(clave, ws_id, mensaje)  -> {"ws_id": ws_id, "data": "<token Fernet>"}
  - descifrar(clave, sobre)        -> el mensaje (dict) o None si no se puede confiar en él
  - ORDENES_WS: órdenes de Central a una WS. Van SIEMPRE cifradas; en claro se descartan.

POR QUÉ FERNET (el enunciado pide justificar el cifrado elegido)
  - Es simétrico: una clave por WS, la que da Central en la autenticación (OK#<clave>).
  - Cifra con AES-128 y firma con HMAC-SHA256: un atacante en medio (MITM) no puede leer
    el mensaje ni cambiarlo sin que se note (descifrar da InvalidToken).
  - Es una implementación ya probada de la librería cryptography: no inventamos criptografía.

EL SOBRE
  ws_id va en claro para que quien recibe sepa qué clave usar. Dentro del token va también
  el ws_id: si no coincide con el de fuera, se rechaza (así WS1 no puede usar su clave para
  hacerse pasar por WS2).
"""

import json

from cryptography.fernet import Fernet, InvalidToken

ORDENES_WS = ("REGAR", "BLOQUEAR", "ACTIVAR")


def cifrar(clave, ws_id, mensaje):
    """Cifra el mensaje (dict) con la clave de la WS y lo mete en un sobre."""
    texto = json.dumps(mensaje, ensure_ascii=False).encode("utf-8")
    token = Fernet(clave.encode()).encrypt(texto)
    return {"ws_id": ws_id, "data": token.decode()}


def descifrar(clave, sobre):
    """Abre el sobre con la clave de la WS. Devuelve el mensaje (dict) o None si:
    no hay clave, el sobre está mal formado, el token se ha modificado o se cifró con otra
    clave, o el ws_id de dentro no coincide con el de fuera."""
    if not clave or not isinstance(sobre, dict):
        return None
    token = sobre.get("data")
    if not isinstance(token, str):
        return None
    try:
        texto = Fernet(clave.encode()).decrypt(token.encode())
        mensaje = json.loads(texto)
    except (InvalidToken, ValueError):   # ValueError: clave mal formada o JSON roto
        return None
    if not isinstance(mensaje, dict) or mensaje.get("ws_id") != sobre.get("ws_id"):
        return None
    return mensaje
