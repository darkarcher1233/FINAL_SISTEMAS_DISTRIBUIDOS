# WaterManagement · Sistemas Distribuidos 26/27 · Release 2 (API REST y Seguridad)

Sistema distribuido que gestiona una red de **estaciones de riego** (Watering Stations, WS) de los
parques y jardines de una ciudad. Una **Central** registra y supervisa las estaciones y autoriza los
riegos que piden los **operarios de campo** (FO); cada estación simula el riego y manda su
telemetría (caudal y volumen) cada segundo.

La Release 2 añade **WM_Registry** (alta y baja de WS por API REST con HTTPS), **WM_W** (oficina
meteorológica con OpenWeather), **API_Central** + **Front** (estado del sistema en el navegador) y
seguridad: credenciales que caducan, autenticación de cada WS en Central dentro de TLS, una clave
Fernet distinta por WS para los mensajes de Kafka, revocación de claves y auditoría.

Grupo: ver `Nombres.txt` · Tareas: tablero de Trello «SD».

## Arquitectura

```
┌──────────────────────────────── Cloud (AWS EC2) ────────────────────────────────┐
│  WM_Central  :995 sockets TLS, :8080 panel        Kafka :993                    │
│  WM_Registry :8443 HTTPS      API_Central :443    Front :80                     │
│  SQLite (volumen compartido por WM_Central, WM_Registry y API_Central)          │
└───────▲──────────────▲──────────────▲───────────────────▲──────────────▲────────┘
        │ sockets TLS  │ HTTPS        │ Kafka (órdenes y  │ Kafka (en    │ REST
        │ REG, VIVO,   │ alta y baja  │ telemetría        │ claro)       │ PUT /api/clima
        │ FUGA...      │              │ cifradas por WS)  │              │
┌───────┴──────────────┴──────────────┴───────┐   ┌───────┴──────────────┴────────┐
│ PC 2: WM_WS (n estaciones)                  │   │ PC 1: WM_FO (n) + WM_W         │
│   WM_WS_M ── sockets (HC 1 s) ── WM_WS_E    │   │   WM_W ── HTTPS ── OpenWeather │
└─────────────────────────────────────────────┘   └────────────────────────────────┘
```

| Módulo | Programa | Habla con | Para qué |
|---|---|---|---|
| **WM_Central** | `python -m WM_Central.WM_Central <puerto> <broker>` | Monitor (sockets), todos (Kafka) | Registra y autentica WS, autoriza riegos, panel, menú de órdenes, SQLite |
| **WM_WS_M** (Monitor) | `python -m WM_WS.WM_WS_M <puerto_engine> <ip_central:puerto> <id_ws> [ubicación]` | Central y Engine (sockets) | Se autentica en Central, health check del Engine cada 1 s, avisa de fugas |
| **WM_WS_E** (Engine) | `python -m WM_WS.WM_WS_E <broker> <ip_monitor:puerto>` | Monitor (sockets), Kafka | Riega: caudal, volumen, electroválvula; menú de la estación |
| **WM_FO** | `python -m WM_FO.WM_FO <broker> <id_operario>` | Kafka | Pide riegos (a mano o desde fichero) y ve el resultado |
| **WM_Registry** | `python -m WM_Registry.WM_Registry [puerto]` | Monitor (HTTPS), SQLite | Alta, consulta y baja de WS; entrega el password que caduca |
| **API_Central** | `python -m API_Central.API_Central` | SQLite, Front, WM_W | API REST con el estado del sistema; recibe el clima; revoca claves |
| **Front** | `npm start` en `Front/` | API_Central | Página web con estaciones, riegos, operarios, alertas y auditoría |
| **WM_W** | `python -m WM_W.WM_W` | OpenWeather, API_Central | Consulta el clima de cada WS cada 4 s y avisa a la Central |

- **Sockets** donde hace falta respuesta inmediata o detectar caídas (autenticación, salud).
- **Kafka** donde varios productores y consumidores intercambian eventos sin conocerse.
- Protocolo completo (mensajes y JSON): [`docs/PROTOCOLO.md`](docs/PROTOCOLO.md).

## Despliegue

**El paso a paso del día de la corrección está en [`docs/GUIA_DESPLIEGUE.md`](docs/GUIA_DESPLIEGUE.md).**
Resumen:

| Dónde | Fichero | Comando |
|---|---|---|
| EC2 (cloud) | `docker-compose.cloud.yml` | `bash deploy/deploy_ec2.sh` (preparación de AWS: [`docs/DESPLIEGUE_AWS.md`](docs/DESPLIEGUE_AWS.md)) |
| PC2 (WS1–WS4) | `docker-compose.ws.yml` | `powershell -ExecutionPolicy Bypass -File .\pc_vlad.ps1` |
| PC1 (FO1–FO4 y WM_W) | `docker-compose.pc1.yml` (incluye `docker-compose.fo.yml`) | `powershell -ExecutionPolicy Bypass -File .\pc_abuda.ps1` |
| Más WS / FO | `nueva_ws.ps1`, `nuevo_fo.ps1` | `.\nueva_ws.ps1 WS5 "Jardín Nuevo"` · `.\nuevo_fo.ps1 FO5` |

En los PCs del laboratorio, `.env` (copia de `.env.example`) con la IP de la EC2. La red de la
universidad solo deja salir a puertos conocidos, así que la EC2 publica cada servicio en uno de ellos:

| Servicio | Puerto en el contenedor | Puerto publicado en la EC2 | Variable |
|---|---|---|---|
| Kafka (EXTERNAL) | 9092 | 993 | `KAFKA_BROKER`, `KAFKA_PORT` |
| WM_Central, sockets (TLS) | 5050 | 995 | `CENTRAL`, `CENTRAL_PORT` |
| API_Central | 5000 | 443 | `API_URL`, `API_PORT` |
| Front | 3000 | 80 | `FRONT_PORT` |
| Panel de WM_Central | 8080 | 8080 | `PANEL_PORT` |
| WM_Registry (HTTPS) | 8443 | 8443 | `REGISTRY`, `REGISTRY_PORT` |

Una sola imagen Docker (`sd-app`, del `Dockerfile`) para todos los módulos; cada contenedor solo
cambia su comando. **CI/CD** GitHub → AWS: `.github/workflows/deploy.yml` ejecuta
`deploy/deploy_ec2.sh` por SSH en cada push a `main`.

## Parámetros (nada fijo en el código)

| Qué | Cómo |
|---|---|
| Puertos, IPs, broker, Id de WS/operario | Argumentos de cada programa (tabla de arriba) |
| Puerto del panel de Central | `PANEL_PORT` (por defecto 8080) |
| Puerto de la pantalla web de Monitor / Engine / FO | `WEB_PORT` (si no, el primero libre desde 8100 / 8200 / 8300) |
| Fichero SQLite de Central | `WATER_DB` (por defecto `water.db`; en la nube `/data/water.db` en un volumen) |
| Carpeta del riego en curso del Engine | `DATOS_DIR` (por defecto `datos`; en Docker un volumen) |
| IP pública y puertos de la nube | `.env` de la EC2: `PUBLIC_IP` y los puertos de la tabla anterior |
| Seguridad | `CENTRAL_TLS`, `CENTRAL_ADMIN_TOKEN`, `TOKEN_CADUCIDAD_MIN`, `KAFKA_PROTOCOLO` |
| Clave de OpenWeather | `OWM_API_KEY` (solo en el `.env` local, nunca en GitHub) |

## WM_W · Oficina meteorológica (Release 2)

Configura `OWM_API_KEY` en el `.env` local. Desde la raíz del repositorio, ejecuta:

```powershell
python -m WM_W.WM_W
```

El módulo consulta OpenWeather cada 4 segundos e imprime la temperatura y el estado de cada estación.
Abre `http://localhost:8400` (o la dirección que imprime WM_W) para ver las lecturas,
el clima y los avisos confirmados por Central. Puedes configurar el puerto con `WEB_PORT`.
Arranca API_Central con las estaciones dadas de alta. WM_W se conecta a `http://127.0.0.1:5000`
por defecto. Si la API está en otra máquina, usa `--api-central URL` o la variable
de entorno `API_CENTRAL_URL`.
En la consola de WM_W, usa **1** para ver las ciudades, **2** para cambiar la ciudad de una
estación y **3** para añadirla al seguimiento. La estación debe estar dada de alta en Central
para que reciba los avisos. Los cambios se guardan en `WM_W/ciudades.json` y adelantan la
siguiente consulta sin reiniciar WM_W.
También puedes usar **Cambiar ciudad** en el panel meteorológico. Selecciona la estación,
escribe la nueva ciudad y pulsa **Guardar ciudad**.
Para probar el flujo, cambia WS1 a `Oymyakon,RU` y después vuelve a una ciudad con clima
favorable. Puedes ver las lecturas en el panel meteorológico y las alertas en
`GET /api/alertas`. También puedes editar el fichero con el módulo en marcha.
Usa `--una-vez` para ejecutar una sola ronda o `--ciudades ruta.json` para usar otro fichero.

## API_Central (Release 2)

Instala las dependencias con `python -m pip install -r requirements.txt`. Desde la raíz
del repositorio, ejecuta `python -m API_Central.API_Central` y prueba
`curl.exe http://localhost:5000/api/ws`.

Usa el mismo `WATER_DB` que Central (por defecto `water.db`). La API consulta
los operarios conectados y los riegos en curso a través del panel en
`http://127.0.0.1:8080/api/estado`. Si Central escucha en otra dirección o puerto,
configura `CENTRAL_ESTADO_URL` con la URL completa de ese endpoint.

Para habilitar la revocación por HTTP, configura el mismo `CENTRAL_ADMIN_TOKEN` en los
procesos de Central y API_Central. La API recibe la autorización en la cabecera
`Authorization: Bearer …`. Al revocar la clave, el Monitor ofrece **Reautenticar** en su
pantalla y en la opción **3** de su consola.
La auditoría se guarda en SQLite y en `auditoria.log` junto a la base de datos. Para usar
otra ruta, define `AUDIT_LOG` en Central, API_Central y Registry.

Seguridad del socket Monitor ⇄ Central: con `CENTRAL_TLS=1` (por defecto en los docker-compose)
va dentro de TLS con el certificado de WM_Registry. El password que entrega Registry caduca a los
`TOKEN_CADUCIDAD_MIN` minutos (1440 por defecto). En Registry, el alta de una WS nueva es libre;
consultar, dar de baja o volver a dar de alta una WS exige `Authorization: Bearer <password de la WS>`
o `Bearer <CENTRAL_ADMIN_TOKEN>`.

| Método y ruta | Respuesta |
|---|---|
| `GET /api/ws` | Estaciones y estado de registro, autenticación, clave y clima |
| `GET /api/fo` | Operarios registrados con presencia reciente en Kafka |
| `GET /api/riegos` | Riegos en curso |
| `GET /api/alertas` | Alertas activas e historial de actualizaciones |
| `GET /api/auditoria?n=50` | Últimos eventos de auditoría |
| `PUT /api/clima/WS1` | Guarda el clima de una estación existente |

El PUT acepta JSON como `{"alerta": true, "temp": -2.0, "lluvia": false, "ciudad": "Yakutsk"}`.
Envía `alerta: false` con la nueva lectura para cancelar la alerta.

## Front web y PC 1 (Release 2)

El Front escucha en `http://localhost:3000` y consulta API_Central cada 2 segundos.
Para usarlo con el lanzador, instala una vez las dependencias con `npm ci --prefix Front`.
También puedes ejecutarlo por separado con `npm start` en `Front/` y elegir el servidor
mediante `API_URL`. En el Compose de la nube se conecta a `http://api_central:5000`
y comparte con Central los datos a través de API_Central.

En el PC 1, configura el broker (`KAFKA_BROKER`), la URL de API_Central en la nube
(`API_URL`) y la clave de OpenWeather (`OWM_API_KEY`) en tu `.env`. Arranca el grupo y
abre el menú meteorológico con:

```powershell
docker compose -f docker-compose.pc1.yml up -d --build
docker attach (docker compose -f docker-compose.pc1.yml ps -q wm_w)
```

Puedes salir de `docker attach` con Ctrl+P y Ctrl+Q sin detener WM_W. Los cambios de ciudad
se guardan en el volumen `ciudades_wm_w` y también se pueden hacer en `http://localhost:8400`.
Las pantallas de los cuatro operarios están en los puertos 8300 a 8303.

## Pantallas

Cada módulo tiene su consola **y** su pantalla web (solo librería estándar: `common/web.py` + `ui/`).

| Módulo | Pantalla | Qué se hace |
|---|---|---|
| Central | `http://<IP_EC2>:8080` | Estaciones por parque, riegos en curso, operarios conectados, alertas climáticas e historial, auditoría y órdenes de riego |
| Oficina meteorológica | `http://localhost:8400` | Temperatura, condición y estado por estación, con confirmación de los avisos de Central |
| Monitor | `:8100`, `:8101`… | Salud del Engine y conexión con Central |
| Engine | `:8200`, `:8201`… | Caudal y volumen en vivo; pedir riego a Central; parar; simular fuga |
| FO | `:8300`, `:8301`… | WS disponibles; pedir riego; fichero de peticiones; telemetría y resumen |

| Color | Estado | Significado |
|---|---|---|
| Verde | `DISPONIBLE` (Available) | Conectada y lista para regar |
| Verde **parpadeando** | `REGANDO` (Watering) | Caudal (L/min), volumen (L) e Id del operario |
| Rojo | `FUGA` (Leak) | El Monitor avisó de una avería (Engine KO o caído) |
| Naranja | `FUERA_SERVICIO` («Out of Service») | Bloqueada por Central |
| Gris | `DESCONECTADA` (Disconnected) | Central no recibe mensajes de vida de su Monitor |

## Funcionamiento

1. Central arranca, lee SQLite y muestra las WS ya registradas como **Desconectadas**.
2. Cada Monitor se **autentica** (`REG#id#ubicación`): Central lo acepta si la WS está dada de alta
   (WS1 y WS2 vienen de serie; otras: panel o menú opción 5) y lo deniega si no
   («WS no registrada») o si ya está conectada desde otro Monitor.
3. Un riego se pide desde el **FO**, desde el **menú de la WS** (`m` en el Engine) o desde
   **Central**. Central comprueba operario y disponibilidad → `AUTORIZADO` + `REGAR` o `DENEGADO`.
4. El Engine riega y manda `TELEMETRIA` cada segundo; Central la muestra y la reenvía solo al FO
   de ese riego. Al acabar (tiempo, parada, fuga, bloqueo) manda `FIN` → Central → `RESUMEN` al FO.
5. Health check cada segundo Monitor → Engine. KO o sin respuesta → `FUGA` (rojo); si estaba
   regando, el riego acaba al instante y se informa a todos.

## Resiliencia

| Cae… | Qué pasa | Detalle |
|---|---|---|
| Monitor | WS Desconectada; el riego acaba; la WS no admite riegos («Averiada») | Latido `VIVO` cada 2 s, 6 s sin él → Desconectada |
| Engine | WS en Fuga; Central avisa al FO; lo regado se guarda en disco y se envía al volver | `datos/riego_<ws>.json` |
| FO | El riego sigue; al volver ve su resultado | Grupo Kafka `fo_<id>` con commit |
| Central | Las WS terminan su riego; no se admiten riegos nuevos; «Imposible conectar con WM_Central» | Al volver procesa lo pendiente (commit tras procesar) |

Pruebas paso a paso: [`docs/PRUEBAS_RESILIENCIA.md`](docs/PRUEBAS_RESILIENCIA.md).

## Estructura

```
WM_Central/                 CORE SYSTEM (en la nube: AWS)
  WM_Central.py             Central: sockets, estados, riegos, menú, resiliencia      (Abde + Vlad)
  db.py                     SQLite: estaciones, operarios, riegos                     (Abde)
  panel.py                  Panel web de Central                                      (Vlad)
WM_WS/                      WATERING STATION (laboratorio, PC 2)
  WM_WS_M.py                Monitor: programa principal                               (Abde)
  monitor_central.py        Monitor ⇄ Central (sockets, latido)                        (Abde)
  monitor_engine.py         Monitor ⇄ Engine (sockets + health check)                  (Vlad)
  monitor_registry.py       Monitor ⇄ Registry (HTTPS): alta, baja, credenciales      (Vlad)
  WM_WS_E.py                Engine: riego, telemetría, menú, riego en disco           (Vlad)
WM_FO/                      FIELD OPERATOR (laboratorio, PC 1)
  WM_FO.py                  Aplicación del operario                                   (Vlad)
  peticiones/               Ficheros de peticiones (modo fichero)
WM_Registry/WM_Registry.py  API REST HTTPS de alta y baja de WS                      (Vlad)
API_Central/API_Central.py  API REST (Flask) con el estado del sistema                (Abde)
Front/                      Página web (Node.js + Express)                            (Abde)
WM_W/WM_W.py · ciudades.json Oficina meteorológica (OpenWeather)                      (Abde)
common/                     sockets_utils · kafka_utils · web · crypto_utils (Fernet) ·
                            audit (auditoría) · admin (token de administrador)
ui/                         Pantallas web (HTML + comun.css / comun.js)
prompts/                    Prompts de IA usados (obligatorio)
docs/                       PROTOCOLO · GUIA_DESPLIEGUE · DESPLIEGUE_AWS · PRUEBAS_RESILIENCIA
tests/                      Tests (pytest) y herramientas de prueba
deploy/deploy_ec2.sh        Despliegue en la EC2
.github/workflows/deploy.yml CI/CD: GitHub → AWS (ejecuta deploy_ec2.sh por SSH)
docker-compose.cloud.yml    Cloud: Kafka + WM_Central + WM_Registry + API_Central + Front + SQLite
docker-compose.ws.yml       PC 2: WS1–WS4         ·  nueva_ws.ps1  para más
docker-compose.pc1.yml      PC 1: WM_W + FO1–FO4 (incluye docker-compose.fo.yml)
docker-compose.fo.yml       PC 1: FO1–FO4         ·  nuevo_fo.ps1  para más
pc_vlad.ps1 · pc_abuda.ps1  Despliegue de cada PC del laboratorio con un solo comando
docker-compose.yml          Solo desarrollo: Kafka en localhost:9092
lanzador.py                 Solo desarrollo: arranca todo un PC desde el navegador (:8000)
Readme.md · Nombres.txt
```

## Desarrollo en local (sin Docker para los módulos)

```powershell
pip install -r requirements.txt
docker compose up -d                                   # Kafka de desarrollo en localhost:9092
python -m WM_Central.WM_Central 5050 localhost:9092
python -m WM_WS.WM_WS_M 6000 127.0.0.1:5050 WS1 "Parque Norte"
python -m WM_WS.WM_WS_E localhost:9092 127.0.0.1:6000
python -m WM_FO.WM_FO localhost:9092 FO1
```

O todo desde el navegador: `python lanzador.py` → `http://localhost:8000`.
En modo local, **Arrancar todo** también inicia **Front de Central** (3000),
API_Central (5000) y la **Oficina meteorológica** (8400). Para WM_W basta con
tener `OWM_API_KEY` en el `.env`.
En modo remoto, indica la URL de API_Central en los ajustes para WM_W y el Front.
Si ejecutas el código desde otra copia del repositorio, puedes indicar tu carpeta habitual
en `WM_CONFIG_DIR` para reutilizar su `.env`, sus credenciales, su SQLite y sus ciudades.

Tests: `python -m pytest` (52 tests, sin Kafka: usan productores falsos y una BD temporal) y
`npm test` en `Front/`.
Panel sin Central ni Kafka: `python -m tests.panel_demo`.
