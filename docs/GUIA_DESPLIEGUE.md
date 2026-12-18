# Guía de despliegue: el día de la corrección

Escenario mínimo de la guía (si no se despliega, la práctica **no es evaluable**):

| Dónde | Qué | Cómo |
|---|---|---|
| **Cloud (AWS EC2)** | Kafka + WM_Central + WM_Registry + API_Central + Front + SQLite | `docker-compose.cloud.yml` (llega YA desplegado) |
| **PC1 del laboratorio** | Varios WM_FO + WM_W | `pc_abuda.ps1` (+ `nuevo_fo.ps1`) |
| **PC2 del laboratorio** | Varias WM_WS (Monitor + Engine) | `pc_vlad.ps1` (+ `nueva_ws.ps1`) |

Todo con Docker, sin IDE. `<IP_EC2>` = IP pública de la EC2. Todos los comandos de los PCs son de
**PowerShell**, en la carpeta del repo, con **Docker Desktop abierto**.

---

## 0. Antes del día (con tiempo)

- [ ] Parte cloud desplegada y probada siguiendo `docs/DESPLIEGUE_AWS.md` (security group con
      993, 995, 8080, 8443, 443 y 80; swap; `bash deploy/deploy_ec2.sh`). Mejor con **Elastic IP** (la IP no cambia).
- [ ] Todo subido a GitHub (`main`) y el profesor con acceso al repo.
- [ ] `Nombres.txt` con los apellidos y los prompts de IA en `prompts/`.
- [ ] Guía de corrección impresa a doble cara con la columna «E.» rellenada.

## 1. Cloud: arrancar y comprobar (EC2)

En el Learner Lab: **Start Lab** (esperar al punto verde) → EC2 → la instancia en «En ejecución».
Si no hay Elastic IP, apuntar la **IP pública nueva**.

```bash
ssh -i labsuser.pem ubuntu@<IP_EC2>            # o ec2-user@ en Amazon Linux
cd ~/FINAL_SISTEMAS_DISTRIBUIDOS
bash deploy/deploy_ec2.sh                      # git pull + IP pública + docker compose up -d --build
docker compose -f docker-compose.cloud.yml ps  # kafka y wm_central "Up"
docker logs -f wm_central                      # "Kafka conectado (kafka:29092)"  (Ctrl+C solo sale del log)
```

Panel: `http://<IP_EC2>:8080` → WS1 y WS2 en **gris** (Desconectadas, leídas de SQLite: punto de la guía).

Dejar abierta esta terminal con `docker logs -f wm_central` (o `docker attach wm_central` para el
menú de Central; salir sin pararla: **Ctrl+P, Ctrl+Q**).

## 2. PC2 (Vlad): estaciones WS1–WS4

```powershell
git clone https://github.com/darkarcher1233/FINAL_SISTEMAS_DISTRIBUIDOS.git   # o: cd ...; git pull
cd FINAL_SISTEMAS_DISTRIBUIDOS
powershell -ExecutionPolicy Bypass -File .\pc_vlad.ps1
```

El script hace todo y para con un mensaje claro si algo falla: `.env` (de `.env.example`, que ya
trae la IP y los puertos de la EC2) → comprueba Kafka, Central y Registry → descarga
`WM_Registry/cert.pem` del propio Registry → `docker compose -f docker-compose.ws.yml up -d --build` →
registra WS1–WS4 en Registry → espera a que Central las acepte. Al final: WS1–WS4 «en Central»
(en el panel, en **verde**) y las pantallas: Monitor WS1 `http://localhost:8100`, Engine WS1 `:8200`,
WS2 `:8101`/`:8201`…

Las credenciales quedan en volúmenes (`wsN_cred`): al repetir el script no se vuelven a registrar.
`-Reregistrar` pide credenciales nuevas para todas.

Ver lo que pasa (una ventana de PowerShell para cada uno):

```powershell
docker logs -f ws1_m          # Monitor WS1: autenticación, health check, FUGA/RESUELTA
docker attach ws1_m           # menú del Monitor: 1 registrarse · 2 baja · 3 reautenticarse
docker attach ws1_e           # menú del Engine: f avería · r reparada · m pedir riego · s parar
```
(Salir de `attach` sin parar el contenedor: **Ctrl+P, Ctrl+Q**.)

## 3. PC1 (Abde): operarios FO1–FO4 y WM_W

```powershell
git clone https://github.com/darkarcher1233/FINAL_SISTEMAS_DISTRIBUIDOS.git   # o: cd ...; git pull
cd FINAL_SISTEMAS_DISTRIBUIDOS
powershell -ExecutionPolicy Bypass -File .\pc_abuda.ps1
```

La primera vez pide la clave de OpenWeather (`OWM_API_KEY`) y la guarda en el `.env`. Después:
comprueba Kafka y API_Central → `docker compose -f docker-compose.pc1.yml up -d --build` (FO1–FO4 +
WM_W) → espera a que FO1 vea Kafka y Central.

```powershell
docker attach fo1             # menú: 1 ver WS · 2 pedir riego · 3 fichero · 0 salir
docker logs -f wm-pc1-wm_w-1  # WM_W: temperatura y alertas de clima de cada WS
```

Pantallas: FO1 `http://localhost:8300`, FO2 `:8301`, FO3 `:8302`, FO4 `:8303`, WM_W `:8400`.
En la nube: panel de Central `http://<IP_EC2>:8080` y Front `http://<IP_EC2>`.

## 4. Demostración (sin interacción: «el sistema se inicia y se observa»)

| Paso | Dónde | Qué se ve |
|---|---|---|
| FO1 → opción 2: `WS1`, `30` | PC1 | Panel: WS1 verde parpadeando con L/min, L y FO1. FO1: AUTORIZADO, telemetría, RESUMEN |
| FO2 → opción 2: `WS1` mientras riega | PC1 | DENEGADO «WS en estado REGANDO» |
| FO1 → opción 3, Enter (`WM_FO/peticiones/fo1.txt`) | PC1 | Modo fichero: una tras otra, 4 s entre ellas; `WS9` → DENEGADO «La WS no existe» |
| `docker attach ws2_e` → `f`, luego `r` | PC2 | Rojo (Fuga) en Central y en el Monitor; un riego en curso acaba e informa al FO; `r` → verde |
| Engine → `m`: `FO1`, `20` | PC2 | Riego pedido desde la propia WS (pasa por Central) |
| Panel (o `docker attach wm_central`): bloquear / activar una o todas | EC2 | Naranja «Out of Service» (corta el riego) / verde |
| Panel: iniciar riego en una o todas | EC2 | Igual que si lo pidiera un operario (operario `CENTRAL`) |

## 5. Más instancias cuando lo pida el profesor (en caliente, sin parar nada)

**Nueva WS** (p. ej. WS3):
1. Darla de alta en Central: panel → «Dar de alta una estación» → `WS3`, `Jardín Nuevo`
   (o `docker attach wm_central` → opción `5`). Sin esto Central la **deniega** («WS no registrada»).
2. En el PC2 (u otro PC con el `.env`):
   ```powershell
   powershell -ExecutionPolicy Bypass -File .\nueva_ws.ps1 WS3 "Jardín Nuevo"
   docker exec ws3_m python -m WM_WS.monitor_registry WS3 "Jardín Nuevo"   # registro en Registry
   ```
   Pantallas: Monitor `http://localhost:8102`, Engine `:8202`. Menú: `docker attach ws3_e`.
   Para verlo sin ejecutarlo: añadir `-SoloMostrar`. Para quitarla: `.\nueva_ws.ps1 WS3 -Quitar`.

**Nuevo FO** (p. ej. FO3, que ya viene dado de alta; otros: panel → «Operarios dados de alta»):
```powershell
powershell -ExecutionPolicy Bypass -File .\nuevo_fo.ps1 FO3
docker attach fo3
```
Pantalla `http://localhost:8302`. Quitar: `.\nuevo_fo.ps1 FO3 -Quitar`.

Puertos de las pantallas: Monitor `8099+N`, Engine `8199+N`, FO `8299+N` (N = número del Id).

## 6. Caídas («crash») que puede pedir el profesor

Detalle y qué debe verse en cada caso: `docs/PRUEBAS_RESILIENCIA.md`. Resumen:

| Matar | Comando | Volver |
|---|---|---|
| Monitor | `docker kill ws1_m` | `docker start ws1_m` |
| Engine | `docker kill ws2_e` | `docker start ws2_e` |
| FO | `docker kill fo2` | `docker start fo2` |
| Central (EC2) | `docker kill wm_central` | `docker start wm_central` |

(O `docker attach <contenedor>` y **Ctrl+C**: sale limpio, sin trazas.) Solo se vuelve a arrancar
lo que se ha matado: lo demás se reconecta solo.

## 7. Si algo falla

| Síntoma | Causa | Solución |
|---|---|---|
| `Test-NetConnection` False | Security group de la EC2 sin 993/995/8080, o IP cambiada | Revisar reglas e IP (`docs/DESPLIEGUE_AWS.md`, A) |
| FO/WS: «Kafka no responde» o «Imposible conectar con WM_Central» y Kafka sin conectar | `.env` sin IP o con otra IP | `Get-Content .env`; corregir la IP (o borrar el `.env`) y volver a lanzar el script |
| Monitor: «ya conectada desde otro Monitor» | Esa WS sigue en marcha en otro PC | Pararla allí (`.\pc_vlad.ps1 -Parar`) |
| Monitor: «CREDENCIALES» | Credenciales viejas (la WS se registró desde otro PC) | `.\pc_vlad.ps1 -Reregistrar` |
| Script: «El certificado de Registry no es de <IP>» | La IP de la EC2 ha cambiado | En la EC2 `bash deploy/deploy_ec2.sh`; nueva IP en `.env.example` y `.env` |
| Todo conecta desde el PC pero Kafka no (sí el panel 8080) | Kafka anuncia otra IP (`PUBLIC_IP` de la EC2 mal) | En la EC2: `bash deploy/deploy_ec2.sh` de nuevo |
| Monitor: «WS no registrada» | Falta el alta | Panel → «Dar de alta una estación» (entra sola en ≤ 3 s) |
| `port is already allocated` | El puerto lo usa otro contenedor o programa (p. ej. una Kafka local en el 9092) | `docker ps`, `docker stop <nombre>` |
| Compose: «Falta KAFKA_BROKER en el .env» | `.env` mal escrito | Borrar el `.env` y volver a lanzar el script (lo copia de `.env.example`) |
| `.\nueva_ws.ps1` no se puede ejecutar | Política de scripts de Windows | `powershell -ExecutionPolicy Bypass -File .\nueva_ws.ps1 ...` |
| Riego de un FO: «Operario no válido» | El operario no existe en Central | Panel → «Operarios dados de alta» |

## 8. Al terminar

```powershell
powershell -ExecutionPolicy Bypass -File .\pc_abuda.ps1 -Parar    # PC1
powershell -ExecutionPolicy Bypass -File .\pc_vlad.ps1 -Parar     # PC2  (+ .\nueva_ws.ps1 WSn -Quitar si se lanzó)
```
La EC2 puede quedarse encendida (o `docker compose -f docker-compose.cloud.yml down`: la BD se conserva).

---

## Prueba sin AWS (dos PCs del laboratorio, para ensayar)

La parte cloud en el **PC2** en vez de en la EC2 (`<IP_PC2>` = `ipconfig` → Dirección IPv4):

```powershell
docker stop broker            # si hay una Kafka de desarrollo (docker-compose.yml) ocupando el 9092
"PUBLIC_IP=<IP_PC2>`nKAFKA_BROKER=<IP_PC2>:9092`nCENTRAL=<IP_PC2>:5050" | Set-Content -Encoding ascii .env
docker compose -f docker-compose.cloud.yml up -d --build
```

Firewall del PC2 (PowerShell **como administrador**, en UNA línea):
```powershell
New-NetFirewallRule -DisplayName "WaterManagement" -Direction Inbound -Protocol TCP -LocalPort 9092,5050,8080 -Action Allow
```

Después, pasos 2 y 3 con `<IP_PC2>` en lugar de `<IP_EC2>`. **Solo para ensayar**: el día de la
corrección Central tiene que estar en la nube.
