"""Cifrado autenticado de mensajes JSON entre Central y el Engine."""

import json

from cryptography.fernet import Fernet


def cifrar(mensaje, clave):
    return Fernet(clave).encrypt(json.dumps(mensaje).encode("utf-8")).decode("ascii")


def descifrar(token, clave):
    return json.loads(Fernet(clave).decrypt(token).decode("utf-8"))
