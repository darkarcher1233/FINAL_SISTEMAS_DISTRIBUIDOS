"""Acceso a la base de datos SQLite de Central."""

import hashlib
import hmac
import os
import sqlite3 #DB
import threading

DB_PATH = os.environ.get("WATER_DB", "water.db")
DB_LOCK = threading.Lock()


def _connect():
    conn = sqlite3.connect(DB_PATH, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    return conn


def crear_tablas():
    """Crea las tablas necesarias y rellena operarios de prueba."""
    with DB_LOCK:
        conn = _connect()
        try:
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS estaciones (
                    id TEXT PRIMARY KEY,
                    ubicacion TEXT,
                    estado TEXT
                )
                """
            )
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS operarios (
                    id TEXT PRIMARY KEY,
                    nombre TEXT
                )
                """
            )
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS riegos (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    ws_id TEXT,
                    operario_id TEXT,
                    inicio TEXT,
                    fin TEXT,
                    volumen_total REAL
                )
                """
            )
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS auditoria (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    fecha TEXT,
                    quien TEXT,
                    ip TEXT,
                    accion TEXT,
                    params TEXT
                )
                """
            )
            # Migración R2: columnas nuevas en estaciones (si ya existen, no hace nada)
            existentes = {f["name"] for f in conn.execute("PRAGMA table_info(estaciones)")}
            for col, tipo in [("password_hash", "TEXT"), ("clave_sim", "TEXT"),
                              ("autenticada", "INTEGER DEFAULT 0"),
                              ("alerta_clima", "INTEGER DEFAULT 0")]:
                if col not in existentes:
                    conn.execute(f"ALTER TABLE estaciones ADD COLUMN {col} {tipo}")
            operarios = [
                ("fo1", "Operario 1"),
                ("fo2", "Operario 2"),
                ("fo3", "Operario 3"),
                ("fo4", "Operario 4"),
            ]
            conn.executemany(
                "INSERT OR IGNORE INTO operarios(id, nombre) VALUES (?, ?)",
                operarios,
            )
            # Las WS ya no vienen sembradas: se dan de alta solo a través de Registry.
            conn.commit()
        finally:
            conn.close()


def _ensure_tables():
    try:
        crear_tablas()
    except sqlite3.Error:
        pass


def get_estaciones():
    """Devuelve la lista de estaciones guardadas en la BD."""
    _ensure_tables()
    with DB_LOCK:
        conn = _connect()
        try:
            filas = conn.execute(
                "SELECT id, ubicacion, estado FROM estaciones ORDER BY id"
            ).fetchall()
            return [(fila["id"], fila["ubicacion"], fila["estado"]) for fila in filas]
        finally:
            conn.close()


def guardar_estacion(id_estacion, ubicacion):
    """Inserta o actualiza una estación."""
    _ensure_tables()
    with DB_LOCK:
        conn = _connect()
        try:
            conn.execute(
                "INSERT INTO estaciones(id, ubicacion, estado) VALUES (?, ?, 'DESCONECTADA') "
                "ON CONFLICT(id) DO UPDATE SET ubicacion = excluded.ubicacion",
                (id_estacion, ubicacion),
            )
            conn.commit()
        finally:
            conn.close()


def set_estado(id_estacion, estado):
    """Actualiza el estado de una estación existente."""
    _ensure_tables()
    with DB_LOCK:
        conn = _connect()
        try:
            conn.execute(
                "INSERT INTO estaciones(id, ubicacion, estado) VALUES (?, '', ?) "
                "ON CONFLICT(id) DO UPDATE SET estado = excluded.estado",
                (id_estacion, estado),
            )
            conn.commit()
        finally:
            conn.close()


def operario_existe(id_operario):
    """Devuelve True si el operario existe en la BD."""
    with DB_LOCK:
        conn = _connect()
        try:
            fila = conn.execute(
                "SELECT 1 FROM operarios WHERE id = ?",
                (id_operario,),
            ).fetchone()
            return fila is not None
        finally:
            conn.close()


def guardar_riego(ws_id, operario_id, inicio, fin, volumen_total):
    """Guarda el resumen final de un riego."""
    with DB_LOCK:
        conn = _connect()
        try:
            conn.execute(
                "INSERT INTO riegos(ws_id, operario_id, inicio, fin, volumen_total) VALUES (?, ?, ?, ?, ?)",
                (ws_id, operario_id, inicio, fin, volumen_total),
            )
            conn.commit()
        finally:
            conn.close()



def get_operarios():
    """Devuelve [(id, nombre)] de los operarios dados de alta."""
    _ensure_tables()
    with DB_LOCK:
        conn = _connect()
        try:
            filas = conn.execute("SELECT id, nombre FROM operarios ORDER BY id").fetchall()
            return [(fila["id"], fila["nombre"]) for fila in filas]
        finally:
            conn.close()


def guardar_operario(id_operario, nombre):
    """Da de alta (o renombra) un operario. El id se guarda en minúsculas, como los de prueba."""
    _ensure_tables()
    with DB_LOCK:
        conn = _connect()
        try:
            conn.execute(
                "INSERT OR REPLACE INTO operarios(id, nombre) VALUES (?, ?)",
                (id_operario.lower(), nombre),
            )
            conn.commit()
        finally:
            conn.close()


# ---------------- Registry (R2) ----------------

def _hash_password(password, salt=None):
    """Devuelve 'salt$hash' (p. ej. hashlib.pbkdf2_hmac con salt aleatorio)."""
    pass


def comprobar_password(password, guardado):
    """True si password coincide con el 'salt$hash' guardado (usar hmac.compare_digest)."""
    pass


def registrar_ws(id_estacion, ubicacion, password):
    """Alta (o re-alta) de una WS: INSERT ... ON CONFLICT con password_hash."""
    pass


def baja_ws(id_estacion):
    """Borra la WS de estaciones. Devuelve True si existía."""
    pass


def get_ws(id_estacion):
    """Devuelve la fila de la WS como dict o None si no existe."""
    pass


def volumen_por_ws():
    """{ws_id: litros suministrados en total} sumando todos los riegos terminados."""
    _ensure_tables()
    with DB_LOCK:
        conn = _connect()
        try:
            filas = conn.execute(
                "SELECT ws_id, COALESCE(SUM(volumen_total), 0) AS total FROM riegos GROUP BY ws_id"
            ).fetchall()
            return {fila["ws_id"]: fila["total"] for fila in filas}
        finally:
            conn.close()
