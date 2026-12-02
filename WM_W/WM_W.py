"""Consulta el tiempo de las estaciones y muestra si pueden regar."""

from __future__ import annotations

import argparse
import json
import math
import os
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from http.client import HTTPException
from pathlib import Path
from urllib.error import HTTPError
from urllib.parse import urlencode
from urllib.request import urlopen


URL_TIEMPO = "https://api.openweathermap.org/data/2.5/weather"
INTERVALO = 4
TIMEOUT = 3
CONDICIONES_ADVERSAS = {"Rain", "Snow", "Drizzle", "Thunderstorm"}
RUTA_CIUDADES = Path(__file__).with_name("ciudades.json")
RUTA_ENV = Path(__file__).resolve().parents[1] / ".env"


class ErrorOpenWeather(Exception):
    """No se ha podido obtener una lectura meteorológica válida."""


def cargar_clave() -> str:
    """Lee la clave del entorno o del .env local (formato VARIABLE=valor)."""
    nombres = ("OWM_API_KEY", "OPEN_WEATHER_API_KEY")
    for nombre in nombres:
        clave = os.environ.get(nombre, "").strip()
        if clave:
            return clave

    if RUTA_ENV.is_file():
        valores = {}
        for linea in RUTA_ENV.read_text(encoding="utf-8-sig").splitlines():
            nombre, _, valor = linea.partition("=")
            if nombre.strip() in nombres:
                valores[nombre.strip()] = valor.strip()
        for nombre in nombres:
            if valores.get(nombre):
                return valores[nombre]

    raise ValueError("Configura OWM_API_KEY en el entorno o en el .env del repositorio.")


def leer_ciudades(ruta: Path) -> dict[str, str]:
    with ruta.open(encoding="utf-8-sig") as fichero:
        ciudades = json.load(fichero)
    if not isinstance(ciudades, dict) or not ciudades or any(
        not estacion.strip() or not isinstance(ciudad, str) or not ciudad.strip()
        for estacion, ciudad in ciudades.items()
    ):
        raise ValueError('ciudades.json debe asociar cada estación a una ciudad, p. ej. {"WS1": "Alicante,ES"}.')
    return {estacion: ciudad.strip() for estacion, ciudad in ciudades.items()}


def consultar_tiempo(ciudad: str, clave: str) -> tuple[float, str]:
    parametros = urlencode({"q": ciudad, "appid": clave, "units": "metric"})
    try:
        with urlopen(f"{URL_TIEMPO}?{parametros}", timeout=TIMEOUT) as respuesta:
            datos = json.load(respuesta)
    except HTTPError as exc:
        exc.close()
        raise ErrorOpenWeather(f"OpenWeather respondió con HTTP {exc.code}") from None
    except (OSError, HTTPException):
        raise ErrorOpenWeather("no se pudo conectar con OpenWeather") from None
    except ValueError:
        raise ErrorOpenWeather("OpenWeather devolvió un JSON inválido") from None

    try:
        temperatura = datos["main"]["temp"]
        condicion = datos["weather"][0]["main"]
        if type(temperatura) not in (int, float) or not math.isfinite(temperatura):
            raise ValueError
        if not isinstance(condicion, str) or not condicion.strip():
            raise ValueError
    except (KeyError, IndexError, TypeError, ValueError, OverflowError):
        raise ErrorOpenWeather("faltan datos meteorológicos válidos en la respuesta") from None

    return temperatura, condicion


def mostrar_tiempo(ruta: Path, clave: str, executor: ThreadPoolExecutor) -> bool:
    try:
        ciudades = leer_ciudades(ruta)
    except (OSError, ValueError) as exc:
        print(f"[WM_W] {ruta.name} · ERROR: {exc}", file=sys.stderr, flush=True)
        return False

    # Las estaciones de la misma ciudad comparten una petición por ronda.
    consultas = {
        ciudad: executor.submit(consultar_tiempo, ciudad, clave)
        for ciudad in dict.fromkeys(ciudades.values())
    }
    todas_correctas = True
    for estacion, ciudad in ciudades.items():
        try:
            temperatura, condicion = consultas[ciudad].result()
        except ErrorOpenWeather as exc:
            print(f"{estacion} · {ciudad} · ERROR: {exc}", file=sys.stderr, flush=True)
            todas_correctas = False
            continue

        alerta = temperatura < 0 or condicion in CONDICIONES_ADVERSAS
        estado = "ALERTA" if alerta else "OK"
        print(f"{estacion} · {ciudad} · {temperatura:.1f} °C · {estado}", flush=True)

    return todas_correctas


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--ciudades", type=Path, default=RUTA_CIUDADES, help="fichero JSON de estaciones y ciudades")
    parser.add_argument("--una-vez", action="store_true", help="consultar una ronda y salir")
    args = parser.parse_args()
    try:
        clave = cargar_clave()
    except (OSError, ValueError) as exc:
        parser.exit(1, f"[WM_W] {exc}\n")

    try:
        with ThreadPoolExecutor(max_workers=8) as executor:
            while True:
                inicio = time.monotonic()
                # Volver a leer el fichero permite cambiar las ciudades en marcha.
                correcto = mostrar_tiempo(args.ciudades, clave, executor)
                if args.una_vez:
                    return 0 if correcto else 1
                time.sleep(max(0, INTERVALO - (time.monotonic() - inicio)))
    except KeyboardInterrupt:
        return 0


if __name__ == "__main__":
    raise SystemExit(main())
