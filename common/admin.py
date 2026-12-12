"""Autorización de acciones administrativas compartida por Central y API_Central."""

import os
from hmac import compare_digest


def autorizado(cabecera):
    token = os.environ.get("CENTRAL_ADMIN_TOKEN")
    return bool(token and compare_digest((cabecera or "").encode(), f"Bearer {token}".encode()))
