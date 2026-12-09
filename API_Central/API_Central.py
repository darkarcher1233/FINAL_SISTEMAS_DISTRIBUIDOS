"""Servicio REST de Release 2 para consultar Central y recibir alertas climáticas."""

import json
import math
import os
import sqlite3
from http.client import HTTPException
from urllib.request import urlopen

from flask import Flask, jsonify, request
from flask_cors import CORS

from WM_Central import db


def leer_estado_central(url):
    with urlopen(url, timeout=2) as respuesta:
        return json.load(respuesta)


def create_app():
    app = Flask(__name__)
    app.config["CENTRAL_ESTADO_URL"] = os.environ.get(
        "CENTRAL_ESTADO_URL", "http://127.0.0.1:8080/api/estado"
    )
    CORS(app, resources={
        r"/api/(ws|fo|riegos|alertas|auditoria)$": {"methods": ["GET", "HEAD"]},
    })
    db.crear_tablas()

    @app.errorhandler(sqlite3.Error)
    def error_sqlite(exc):
        app.logger.error("Error en SQLite", exc_info=exc)
        return jsonify(error="No se pudo completar la operación en SQLite."), 500

    @app.get("/api/ws")
    def estaciones():
        return jsonify(db.get_estado_estaciones())

    def consulta_en_vivo(campo):
        try:
            estado = leer_estado_central(app.config["CENTRAL_ESTADO_URL"])
        except (OSError, HTTPException, ValueError):
            return None
        if isinstance(estado, dict) and isinstance(estado.get(campo), list):
            return estado[campo]
        return None

    @app.get("/api/fo")
    def operarios():
        conectados = consulta_en_vivo("operarios_conectados")
        if conectados is None:
            return jsonify(error="Central no tiene disponible la presencia de operarios."), 503
        return jsonify(conectados)

    @app.get("/api/riegos")
    def riegos():
        estaciones = consulta_en_vivo("estaciones")
        if estaciones is None:
            return jsonify(error="Central no tiene disponible el estado de los riegos."), 503
        return jsonify([
            {
                "ws_id": ws["id"],
                "operario_id": ws["operario"],
                "inicio": ws.get("inicio_riego"),
                "duracion": ws["duracion"],
                "segundos": ws["segundos"],
                "caudal": ws["caudal"],
                "volumen": ws["volumen"],
            }
            for ws in estaciones if ws["estado"] == "REGANDO"
        ])

    @app.get("/api/alertas")
    def alertas():
        return jsonify(db.get_alertas_clima())

    @app.get("/api/auditoria")
    def auditoria():
        try:
            limite = int(request.args.get("n", "50"))
        except ValueError:
            limite = 0
        if not 0 < limite < 2**63:
            return jsonify(error="n debe ser un entero positivo válido."), 400
        return jsonify(db.get_auditoria(limite))

    @app.put("/api/lectura-clima/<ws_id>")
    def lectura_clima(ws_id):
        lectura = request.get_json(silent=True)
        if not isinstance(lectura, dict):
            return jsonify(error="Se esperaba un objeto JSON."), 400
        ciudad, condicion = lectura.get("ciudad"), lectura.get("condicion")
        temp, alerta = lectura.get("temp"), lectura.get("alerta")
        try:
            valido = type(temp) in (float, int) and math.isfinite(temp)
        except OverflowError:
            valido = False
        if not valido or not isinstance(alerta, bool):
            return jsonify(error="Temperatura o estado de alerta inválidos."), 400
        if not all(isinstance(valor, str) and valor.strip() for valor in (ciudad, condicion)):
            return jsonify(error="Ciudad y condición deben ser textos no vacíos."), 400
        if not db.guardar_lectura_clima(ws_id, ciudad.strip(), float(temp), condicion.strip(), alerta):
            return jsonify(error="Estación no encontrada."), 404
        return jsonify(ws_id=ws_id, ok=True)

    @app.put("/api/clima/<ws_id>")
    def clima(ws_id):
        lectura = request.get_json(silent=True)
        if not isinstance(lectura, dict):
            return jsonify(error="Se esperaba un objeto JSON."), 400

        alerta, lluvia = lectura.get("alerta"), lectura.get("lluvia")
        if not isinstance(alerta, bool) or not isinstance(lluvia, bool):
            return jsonify(error="alerta y lluvia deben ser booleanos."), 400

        ciudad = lectura.get("ciudad")
        if not isinstance(ciudad, str) or not ciudad.strip():
            return jsonify(error="ciudad debe ser un texto no vacío."), 400

        temp = lectura.get("temp")
        try:
            temperatura_valida = type(temp) in (float, int) and math.isfinite(temp)
        except OverflowError:
            temperatura_valida = False
        if not temperatura_valida:
            return jsonify(error="temp debe ser un número finito."), 400

        guardada = db.guardar_estado_clima(ws_id, alerta, float(temp), lluvia, ciudad.strip())
        if not guardada:
            return jsonify(error="Estación no encontrada."), 404
        return jsonify(ws_id=ws_id, alerta_clima=alerta)

    return app


if __name__ == "__main__":
    create_app().run(port=5000, load_dotenv=False)
