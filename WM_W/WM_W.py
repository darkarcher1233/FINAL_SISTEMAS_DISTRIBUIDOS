"""Consulta el tiempo de las estaciones y notifica cambios de alerta a API_Central."""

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
from tempfile import NamedTemporaryFile
from threading import Event, Lock, Thread
from urllib.error import HTTPError
from urllib.parse import quote, urlencode, urlsplit
from urllib.request import Request, urlopen

from common.web import iniciar_web


URL_TIEMPO = "https://api.openweathermap.org/data/2.5/weather"
INTERVALO = 4
TIMEOUT = 3
CONDICIONES_LLUVIA = {"Rain", "Drizzle", "Thunderstorm"}
URL_API_CENTRAL = "http://127.0.0.1:5000"
DIRECTORIO_CONFIG = Path(os.environ.get("WM_CONFIG_DIR") or Path(__file__).resolve().parents[1])
RUTA_CIUDADES = DIRECTORIO_CONFIG / "WM_W" / "ciudades.json"
RUTA_ENV = DIRECTORIO_CONFIG / ".env"


class ErrorOpenWeather(Exception):
    """No se ha podido obtener una lectura meteorológica válida."""


class ErrorAPICentral(Exception):
    """No se ha podido confirmar una operación en API_Central."""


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


class Ciudades:
    """Configuración compartida entre el menú y el hilo de consultas."""

    def __init__(self, ruta: Path):
        self.ruta = ruta
        self._lock = Lock()
        self._mapa: dict[str, str] = {}

    def ver(self) -> dict[str, str]:
        with self._lock:
            self._mapa = leer_ciudades(self.ruta)
            return self._mapa.copy()

    def guardar(self, estacion: str, ciudad: str, *, nueva: bool):
        estacion, ciudad = estacion.strip(), ciudad.strip()
        if not estacion or not ciudad:
            raise ValueError("La estación y la ciudad son obligatorias.")

        with self._lock:
            # Recoge las ediciones manuales del JSON antes de aplicar el cambio.
            self._mapa = leer_ciudades(self.ruta)
            if nueva and estacion in self._mapa:
                raise ValueError(f"{estacion} ya está configurada. Usa la opción 2 para cambiar su ciudad.")
            if not nueva and estacion not in self._mapa:
                raise ValueError(f"{estacion} no está configurada. Usa la opción 3 para añadirla.")
            actualizado = {**self._mapa, estacion: ciudad}
            self._guardar_json(actualizado)
            self._mapa = actualizado

    def _guardar_json(self, ciudades: dict[str, str]):
        # El fichero temporal está en el mismo directorio para reemplazar el JSON de una vez.
        temporal = None
        try:
            with NamedTemporaryFile(mode="w", encoding="utf-8", dir=self.ruta.parent, delete=False) as fichero:
                temporal = Path(fichero.name)
                json.dump(ciudades, fichero, ensure_ascii=False, indent=2)
                fichero.write("\n")
            temporal.replace(self.ruta)
        finally:
            if temporal is not None:
                temporal.unlink(missing_ok=True)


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


def consultar_api(url: str, ruta: str, lectura: dict | None = None):
    datos = None if lectura is None else json.dumps(lectura).encode("utf-8")
    try:
        peticion = Request(
            f"{url}{ruta}",
            data=datos,
            headers={"Content-Type": "application/json"} if datos is not None else {},
            method="PUT" if datos is not None else "GET",
        )
        with urlopen(peticion, timeout=TIMEOUT) as respuesta:
            return json.load(respuesta)
    except HTTPError as exc:
        exc.close()
        raise ErrorAPICentral(f"API_Central respondió con HTTP {exc.code}") from None
    except (OSError, HTTPException, ValueError):
        raise ErrorAPICentral("no se pudo obtener una respuesta válida de API_Central") from None


def notificar_cambios(url: str, lecturas: dict, confirmadas: dict[str, bool],
                      executor: ThreadPoolExecutor) -> bool:
    if lecturas.keys() - confirmadas.keys():
        # Recupera el estado persistido de las estaciones nuevas o de envíos sin confirmar.
        try:
            estaciones = consultar_api(url, "/api/ws")
        except ErrorAPICentral as exc:
            print(f"[WM_W] ERROR: {exc}", file=sys.stderr, flush=True)
            return False
        if not isinstance(estaciones, list):
            print("[WM_W] ERROR: API_Central no devolvió una lista de estaciones", file=sys.stderr, flush=True)
            return False
        for estacion in estaciones:
            if isinstance(estacion, dict):
                ws_id = estacion.get("id")
                estado = estacion.get("alerta_clima")
                if isinstance(ws_id, str) and ws_id in lecturas and isinstance(estado, bool):
                    confirmadas.setdefault(ws_id, estado)

    envios = {}
    correcto = True
    for ws_id, lectura in lecturas.items():
        if ws_id not in confirmadas:
            print(f"{ws_id} · ERROR: estación no disponible en API_Central", file=sys.stderr, flush=True)
            correcto = False
        elif lectura["alerta"] != confirmadas[ws_id]:
            ruta = f"/api/clima/{quote(ws_id, safe='')}"
            envios[ws_id] = executor.submit(consultar_api, url, ruta, lectura)

    for ws_id, envio in envios.items():
        try:
            confirmado = envio.result()
            alerta = lecturas[ws_id]["alerta"]
            if (
                not isinstance(confirmado, dict)
                or confirmado.get("ws_id") != ws_id
                or confirmado.get("alerta_clima") is not alerta
            ):
                raise ErrorAPICentral("API_Central no confirmó el estado de la alerta")
        except ErrorAPICentral as exc:
            # La petición puede haberse guardado aunque se pierda su respuesta.
            confirmadas.pop(ws_id, None)
            print(f"{ws_id} · ERROR: {exc}", file=sys.stderr, flush=True)
            correcto = False
        else:
            confirmadas[ws_id] = alerta
            cambio = "ALERTA" if alerta else "CANCELACIÓN"
            print(f"{ws_id} · {cambio} notificada a API_Central", flush=True)

    return correcto


def mostrar_tiempo(config: Ciudades, clave: str, executor: ThreadPoolExecutor,
                   url_api: str, confirmadas: dict[str, bool], publicar=None) -> bool:
    try:
        ciudades = config.ver()
    except (OSError, ValueError) as exc:
        error = f"{config.ruta.name} · {exc}"
        print(f"[WM_W] ERROR: {error}", file=sys.stderr, flush=True)
        if publicar:
            publicar(error=error)
        return False

    # Las estaciones de la misma ciudad comparten una petición por ronda.
    consultas = {
        ciudad: executor.submit(consultar_tiempo, ciudad, clave)
        for ciudad in dict.fromkeys(ciudades.values())
    }
    lecturas = {}
    estaciones_web = []
    todas_correctas = True
    for estacion, ciudad in ciudades.items():
        vista = {"id": estacion, "ciudad": ciudad}
        estaciones_web.append(vista)
        try:
            temperatura, condicion = consultas[ciudad].result()
        except ErrorOpenWeather as exc:
            vista["error"] = str(exc)
            print(f"{estacion} · {ciudad} · ERROR: {exc}", file=sys.stderr, flush=True)
            todas_correctas = False
            continue

        # Las temperaturas inferiores a cero también activan la alerta.
        lluvia = condicion in CONDICIONES_LLUVIA

        alerta = temperatura < 0 or lluvia or condicion == "Snow"
        lecturas[estacion] = {"alerta": alerta, "temp": temperatura, "lluvia": lluvia, "ciudad": ciudad}
        vista.update(alerta=alerta, temp=temperatura, condicion=condicion)
        estado = "ALERTA" if alerta else "OK"
        print(f"{estacion} · {ciudad} · {temperatura:.1f} °C · {estado}", flush=True)

    envios_lectura = {
        vista["id"]: executor.submit(
            consultar_api, url_api, f"/api/lectura-clima/{quote(vista['id'], safe='')}",
            {"ciudad": vista["ciudad"], "temp": vista["temp"],
             "condicion": vista["condicion"], "alerta": vista["alerta"]},
        )
        for vista in estaciones_web if "error" not in vista
    }
    for ws_id, envio in envios_lectura.items():
        try:
            respuesta = envio.result()
            if not isinstance(respuesta, dict) or respuesta.get("ok") is not True:
                raise ErrorAPICentral("lectura no confirmada")
        except ErrorAPICentral as exc:
            print(f"{ws_id} · ERROR al enviar lectura: {exc}", file=sys.stderr, flush=True)
            todas_correctas = False

    notificadas = notificar_cambios(url_api, lecturas, confirmadas, executor)
    if publicar:
        for vista in estaciones_web:
            vista["confirmada"] = confirmadas.get(vista["id"])
        publicar(estaciones=estaciones_web, actualizada=time.time(), error=None)
    return todas_correctas and notificadas


def menu(config: Ciudades, cambio: Event):
    opciones = "1 Ver ciudades | 2 Cambiar ciudad | 3 Añadir estación | 0 Salir"
    print(opciones, flush=True)
    while True:
        opcion = input("WM_W > ").strip()
        try:
            if opcion == "0":
                return
            if opcion == "1":
                for estacion, ciudad in config.ver().items():
                    print(f"{estacion}: {ciudad}", flush=True)
            elif opcion in ("2", "3"):
                estacion = input("Estación (p. ej. WS1): ")
                ciudad = input("Ciudad (p. ej. Oymyakon,RU): ")
                config.guardar(estacion, ciudad, nueva=opcion == "3")
                cambio.set()
                print(f"{estacion.strip()}: {ciudad.strip()} guardada.", flush=True)
            else:
                print(opciones, flush=True)
        except (OSError, ValueError) as exc:
            print(f"[WM_W] {exc}", file=sys.stderr, flush=True)


def cambiar_ciudad_web(config: Ciudades, cambio: Event, cuerpo: dict):
    estacion, ciudad = cuerpo.get("estacion"), cuerpo.get("ciudad")
    if not isinstance(estacion, str) or not isinstance(ciudad, str):
        raise ValueError("Selecciona una estación e introduce la ciudad.")
    config.guardar(estacion, ciudad, nueva=False)
    cambio.set()
    return {"ok": True, "mensaje": f"Ciudad de {estacion.strip()} guardada: {ciudad.strip()}."}


def consultar_periodicamente(config: Ciudades, clave: str, url_api: str, publicar, cambio: Event, detener: Event):
    confirmadas = {}
    with ThreadPoolExecutor(max_workers=8) as executor:
        while not detener.is_set():
            inicio = time.monotonic()
            cambio.clear()
            if detener.is_set():
                break
            mostrar_tiempo(config, clave, executor, url_api, confirmadas, publicar)
            cambio.wait(max(0, INTERVALO - (time.monotonic() - inicio)))


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--ciudades", type=Path, default=RUTA_CIUDADES, help="fichero JSON de estaciones y ciudades")
    parser.add_argument("--una-vez", action="store_true", help="consultar una ronda y salir")
    parser.add_argument("--api-central", default=os.environ.get("API_CENTRAL_URL", URL_API_CENTRAL),
                        help="URL base de API_Central")
    args = parser.parse_args()
    url_api = args.api_central.rstrip("/")
    try:
        url = urlsplit(url_api)
        if url.scheme not in ("http", "https") or not url.hostname or url.query or url.fragment:
            raise ValueError
        url.port  # Valida el puerto si está presente.
    except ValueError:
        parser.error("--api-central requiere una URL base HTTP o HTTPS, p. ej. http://localhost:5000")

    try:
        clave = cargar_clave()
    except (OSError, ValueError) as exc:
        parser.exit(1, f"[WM_W] {exc}\n")

    config = Ciudades(args.ciudades.resolve())
    if args.una_vez:
        with ThreadPoolExecutor(max_workers=8) as executor:
            return 0 if mostrar_tiempo(config, clave, executor, url_api, {}) else 1

    estado_web = {"estaciones": [], "actualizada": None, "error": None}

    def publicar(**cambios):
        nonlocal estado_web
        estado_web = {**estado_web, **cambios}

    cambio, detener = Event(), Event()
    servidor = iniciar_web(
        "meteorologia.html", lambda: estado_web,
        acciones={"cambiar-ciudad": lambda cuerpo: cambiar_ciudad_web(config, cambio, cuerpo)},
        puerto_defecto=8400, nombre="Oficina meteorológica", solo_post_json=True,
    )
    if servidor is None:
        return 1
    hilo_consultas = Thread(target=consultar_periodicamente,
                            args=(config, clave, url_api, publicar, cambio, detener),
                            name="WM_W-consultas")
    hilo_consultas.start()
    try:
        try:
            menu(config, cambio)
        except EOFError:
            print("[WM_W] Sin teclado. Puedes cambiar las ciudades desde el panel web o el fichero JSON.", flush=True)
            detener.wait()
    except KeyboardInterrupt:
        pass
    finally:
        detener.set()
        cambio.set()
        hilo_consultas.join()
        servidor.shutdown()
        servidor.server_close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
