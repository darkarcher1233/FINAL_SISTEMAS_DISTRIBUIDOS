"""Acceso a la base de datos SQLite de Central."""

import hashlib
import hmac
import json
import os
import sqlite3 #DB
import threading
from contextlib import closing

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
            conn.execute("BEGIN IMMEDIATE")
            # Los operarios de prueba solo se siembran al crear la tabla: si se eliminan desde
            # Central, no vuelven a aparecer (crear_tablas se llama en cada consulta).
            tabla_operarios_nueva = conn.execute(
                "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'operarios'"
            ).fetchone() is None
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
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS alertas (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    ws_id TEXT NOT NULL,
                    alerta INTEGER NOT NULL,
                    temp REAL NOT NULL,
                    lluvia INTEGER NOT NULL,
                    ciudad TEXT NOT NULL,
                    fecha TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now'))
                )
                """
            )
            conn.execute("CREATE INDEX IF NOT EXISTS idx_alertas_ws ON alertas(ws_id, id)")
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS clima_actual (
                    ws_id TEXT PRIMARY KEY,
                    ciudad TEXT NOT NULL,
                    temp REAL NOT NULL,
                    condicion TEXT NOT NULL,
                    alerta INTEGER NOT NULL,
                    fecha TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now'))
                )
                """
            )
            # Migración R2: columnas nuevas en estaciones (si ya existen, no hace nada)
            existentes = {f["name"] for f in conn.execute("PRAGMA table_info(estaciones)")}
            for col, tipo in [("password_hash", "TEXT"), ("clave_sim", "TEXT"),
                              ("autenticada", "INTEGER DEFAULT 0"),
                              ("alerta_clima", "INTEGER DEFAULT 0"),
                              ("clave_revocada", "INTEGER NOT NULL DEFAULT 0"),
                              ("password_caduca", "REAL")]:   # epoch en s; NULL = no caduca
                if col not in existentes:
                    conn.execute(f"ALTER TABLE estaciones ADD COLUMN {col} {tipo}")
            if "bloqueo_manual" not in existentes:
                conn.execute("ALTER TABLE estaciones ADD COLUMN bloqueo_manual INTEGER NOT NULL DEFAULT 0")
                conn.execute("UPDATE estaciones SET bloqueo_manual = 1 WHERE estado = 'FUERA_SERVICIO'")
            operarios = [
                ("fo1", "Operario 1"),
                ("fo2", "Operario 2"),
                ("fo3", "Operario 3"),
                ("fo4", "Operario 4"),
            ]
            if tabla_operarios_nueva:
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


def set_estado(id_estacion, estado, *, bloqueo_manual=None):
    """Actualiza el estado de una estación existente."""
    _ensure_tables()
    with DB_LOCK:
        conn = _connect()
        try:
            conn.execute(
                "INSERT INTO estaciones(id, ubicacion, estado, bloqueo_manual) VALUES (?, '', ?, COALESCE(?, 0)) "
                "ON CONFLICT(id) DO UPDATE SET estado = excluded.estado, "
                "bloqueo_manual = COALESCE(?, estaciones.bloqueo_manual)",
                (id_estacion, estado, bloqueo_manual, bloqueo_manual),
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


def baja_operario(id_operario):
    """Borra un operario. Devuelve True si existía."""
    _ensure_tables()
    with DB_LOCK:
        conn = _connect()
        try:
            cur = conn.execute("DELETE FROM operarios WHERE id = ?", (id_operario.lower(),))
            conn.commit()
            return cur.rowcount > 0
        finally:
            conn.close()


def get_estado_estaciones():
    """Datos públicos de las WS, sin hashes ni claves."""
    with DB_LOCK, closing(_connect()) as conn:
        filas = conn.execute(
            """
            SELECT e.id, e.ubicacion AS ciudad, e.estado, e.password_hash IS NOT NULL AS registrada,
                   e.autenticada, NULLIF(e.clave_sim, '') IS NOT NULL AS token_activo,
                   e.alerta_clima, e.bloqueo_manual, e.clave_revocada,
                   c.ciudad AS clima_ciudad, c.temp AS clima_temp, c.condicion AS clima_condicion,
                   c.alerta AS clima_alerta, c.fecha AS clima_fecha
            FROM estaciones e LEFT JOIN clima_actual c ON c.ws_id = e.id ORDER BY e.id
            """
        )
        estaciones = []
        for fila in filas:
            estacion = dict(fila)
            for campo in ("registrada", "autenticada", "token_activo", "alerta_clima", "bloqueo_manual", "clave_revocada"):
                estacion[campo] = bool(estacion[campo])
            clima = {campo: estacion.pop(f"clima_{campo}") for campo in ("ciudad", "temp", "condicion", "alerta", "fecha")}
            if clima["fecha"] is not None:
                clima["alerta"] = bool(clima["alerta"])
                estacion["lectura_clima"] = clima
            else:
                estacion["lectura_clima"] = None
            estaciones.append(estacion)
        return estaciones


def get_controles_riego(ws_id=None):
    """Devuelve los bloqueos persistidos y la clave de las WS para uso interno de Central."""
    consulta = "SELECT id, alerta_clima, bloqueo_manual, clave_sim, clave_revocada FROM estaciones"
    with DB_LOCK, closing(_connect()) as conn:
        filas = conn.execute(consulta) if ws_id is None else conn.execute(consulta + " WHERE id = ?", (ws_id,))
        return {fila["id"]: dict(fila) for fila in filas}


def guardar_estado_clima(ws_id, alerta, temp, lluvia, ciudad):
    """Devuelve si la alerta cambió, o None cuando la WS no existe."""
    lectura = (alerta, temp, lluvia, ciudad)
    with DB_LOCK, closing(_connect()) as conn, conn:
        conn.execute("BEGIN IMMEDIATE")
        estado = conn.execute("SELECT alerta_clima FROM estaciones WHERE id = ?", (ws_id,)).fetchone()
        if estado is None:
            return None
        conn.execute(
            "UPDATE estaciones SET alerta_clima = ? WHERE id = ?", (alerta, ws_id)
        )
        anterior = conn.execute(
            "SELECT alerta, temp, lluvia, ciudad FROM alertas WHERE ws_id = ? ORDER BY id DESC LIMIT 1",
            (ws_id,),
        ).fetchone()
        if anterior is None or tuple(anterior) != lectura:
            conn.execute(
                "INSERT INTO alertas (ws_id, alerta, temp, lluvia, ciudad) VALUES (?, ?, ?, ?, ?)",
                (ws_id, *lectura),
            )
        return bool(estado["alerta_clima"]) != alerta


def guardar_lectura_clima(ws_id, ciudad, temp, condicion, alerta):
    """Guarda la lectura reciente sin añadir entradas al historial de alertas."""
    with DB_LOCK, closing(_connect()) as conn, conn:
        existe = conn.execute("SELECT 1 FROM estaciones WHERE id = ?", (ws_id,)).fetchone()
        if not existe:
            return False
        conn.execute(
            """
            INSERT INTO clima_actual (ws_id, ciudad, temp, condicion, alerta, fecha)
            VALUES (?, ?, ?, ?, ?, strftime('%Y-%m-%dT%H:%M:%fZ', 'now'))
            ON CONFLICT(ws_id) DO UPDATE SET ciudad=excluded.ciudad, temp=excluded.temp,
                condicion=excluded.condicion, alerta=excluded.alerta, fecha=excluded.fecha
            """,
            (ws_id, ciudad, temp, condicion, alerta),
        )
        return True


def get_lecturas_clima():
    with DB_LOCK, closing(_connect()) as conn:
        filas = conn.execute("SELECT ws_id, ciudad, temp, condicion, alerta, fecha FROM clima_actual")
        return {fila["ws_id"]: {**dict(fila), "alerta": bool(fila["alerta"])} for fila in filas}


def get_alertas_clima(limite_historial=-1):
    """Devuelve todas las alertas vigentes y el historial, del más reciente al más antiguo."""
    with DB_LOCK, closing(_connect()) as conn, conn:
        conn.execute("BEGIN")
        activas = conn.execute(
            """
            SELECT a.id, a.ws_id, a.alerta, a.temp, a.lluvia, a.ciudad, a.fecha
            FROM estaciones AS e
            JOIN alertas AS a ON a.id = (
                SELECT id FROM alertas WHERE ws_id = e.id ORDER BY id DESC LIMIT 1
            )
            WHERE e.alerta_clima = 1 AND a.alerta = 1
            ORDER BY a.id DESC
            """
        ).fetchall()
        historial = conn.execute(
            "SELECT id, ws_id, alerta, temp, lluvia, ciudad, fecha FROM alertas ORDER BY id DESC LIMIT ?",
            (limite_historial,),
        ).fetchall()

    return {
        "activas": [dict(fila, alerta=bool(fila["alerta"]), lluvia=bool(fila["lluvia"])) for fila in activas],
        "historial": [dict(fila, alerta=bool(fila["alerta"]), lluvia=bool(fila["lluvia"])) for fila in historial],
    }


def guardar_auditoria(evento):
    with DB_LOCK, closing(_connect()) as conn, conn:
        conn.execute(
            "INSERT INTO auditoria(fecha, quien, ip, accion, params) VALUES (?, ?, ?, ?, ?)",
            (evento["fecha"], evento["quien"], evento["ip"], evento["accion"],
             json.dumps(evento["params"], ensure_ascii=False)),
        )


def get_auditoria(limite):
    """Devuelve los últimos eventos de auditoría, del más reciente al más antiguo."""
    with DB_LOCK, closing(_connect()) as conn:
        filas = conn.execute(
            "SELECT id, fecha, quien, ip, accion, params FROM auditoria ORDER BY id DESC LIMIT ?",
            (limite,),
        )
        return [dict(fila) for fila in filas]


# ---------------- Registry (R2) ----------------

def _hash_password(password, salt=None):
    if salt is None:
        salt = os.urandom(16).hex()

    h = hashlib.pbkdf2_hmac("sha256", password.encode(), salt.encode(), 100_000).hex()
    return salt + "$" + h


def comprobar_password(password, guardado):
    salt, hash_guardado = guardado.split("$")

    # считаем хеш присланного пароля с ТОЙ ЖЕ солью
    nuevo = _hash_password(password, salt)       # "соль$новый_хеш"
    hash_nuevo = nuevo.split("$")[1]

    # совпали? значит пароль правильный
    return hmac.compare_digest(hash_nuevo, hash_guardado)


def registrar_ws(id_estacion, ubicacion, password, caduca=None):
    """Alta (o re-alta) de una WS con su password_hash. caduca: epoch (s) en que el password deja
    de valer para autenticarse en Central; None = no caduca."""
    _ensure_tables()
    ph = _hash_password(password)
    with DB_LOCK:
        conn = _connect()
        try:
            conn.execute(
                "INSERT INTO estaciones(id, ubicacion, estado, password_hash, password_caduca) "
                "VALUES (?, ?, 'DESCONECTADA', ?, ?) "
                "ON CONFLICT(id) DO UPDATE SET ubicacion = excluded.ubicacion, "
                "password_hash = excluded.password_hash, password_caduca = excluded.password_caduca",
                (id_estacion, ubicacion, ph, caduca),
            )
            conn.commit()
        finally:
            conn.close()


def baja_ws(id_estacion):
    """Borra la WS de estaciones. Devuelve True si existía."""
    _ensure_tables()
    with DB_LOCK:
        conn = _connect()
        try:
            cur = conn.execute("DELETE FROM estaciones WHERE id = ?", (id_estacion,))
            conn.commit()
            return cur.rowcount > 0
        finally:
            conn.close()


def get_ws(id_estacion):
    """Devuelve la fila de la WS como dict o None si no existe."""
    _ensure_tables()
    with DB_LOCK:
        conn = _connect()
        try:
            fila = conn.execute(
                "SELECT * FROM estaciones WHERE id = ?", (id_estacion,)
            ).fetchone()
            return dict(fila) if fila else None
        finally:
            conn.close()


def guardar_clave(id_estacion, clave):
    """Guarda la clave de cifrado de una WS y la marca como autenticada."""
    _ensure_tables()
    with DB_LOCK:
        conn = _connect()
        try:
            conn.execute(
                "UPDATE estaciones SET clave_sim = ?, autenticada = 1, clave_revocada = 0 WHERE id = ?",
                (clave, id_estacion),
            )
            conn.commit()
        finally:
            conn.close()


def invalidar_clave(ws_id):
    """Invalida la sesión y guarda el bloqueo incluso si Central se reinicia."""
    with DB_LOCK, closing(_connect()) as conn, conn:
        return bool(conn.execute(
            "UPDATE estaciones SET clave_sim = NULL, autenticada = 0, clave_revocada = 1, "
            "estado = 'FUERA_SERVICIO' WHERE id = ? AND clave_sim IS NOT NULL",
            (ws_id,),
        ).rowcount)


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
