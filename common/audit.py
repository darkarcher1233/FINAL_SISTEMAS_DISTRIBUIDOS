"""Registro de eventos de Central, Registry y API_Central."""

import json
import logging
import os
import sqlite3
from datetime import datetime, timezone
from pathlib import Path

from WM_Central import db


def audit(accion, quien, ip=None, params=None):
    evento = {
        "fecha": datetime.now(timezone.utc).isoformat(timespec="milliseconds"),
        "quien": quien,
        "ip": ip,
        "accion": accion,
        "params": params or {},
    }
    try:
        db.guardar_auditoria(evento)
    except sqlite3.Error:
        logging.getLogger(__name__).exception("Error al guardar el evento de auditoría en SQLite")
    ruta = Path(os.environ.get("AUDIT_LOG") or Path(db.DB_PATH).with_name("auditoria.log"))
    try:
        with ruta.open("a", encoding="utf-8") as fichero:
            fichero.write(json.dumps(evento, ensure_ascii=False) + "\n")
    except OSError:
        logging.getLogger(__name__).exception("Error al escribir el fichero de auditoría")
