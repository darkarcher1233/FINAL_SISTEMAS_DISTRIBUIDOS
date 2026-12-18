# pc_abuda.ps1: PC 1 del laboratorio (Abde): operarios FO1–FO4 y WM_W (clima) con Docker
#
# Uso (PowerShell en la raíz del repo, con Docker Desktop abierto):
#   powershell -ExecutionPolicy Bypass -File .\pc_abuda.ps1
#   powershell -ExecutionPolicy Bypass -File .\pc_abuda.ps1 -OwmKey <clave>   # sin que la pregunte
#   powershell -ExecutionPolicy Bypass -File .\pc_abuda.ps1 -Parar            # al terminar
#
# Hace, en orden (se puede repetir):
#   1. .env: lo copia de .env.example si no existe y pide la clave de OpenWeather si falta
#   2. Comprueba que se llega a Kafka y a API_Central de la EC2 (con KAFKA_PROTOCOLO=SSL, baja también el certificado)
#   3. docker compose -f docker-compose.pc1.yml up -d --build   (FO1–FO4 + WM_W)
#   4. Espera a que FO1 conecte con Kafka y enseña las pantallas
param(
    [string]$OwmKey,
    [switch]$Parar
)
# Sin "Stop": en PowerShell 5.1 convertiría en excepción cualquier aviso de docker por stderr.
Set-Location $PSScriptRoot
$COMPOSE = "docker-compose.pc1.yml"

function Write-Paso($texto) { Write-Host "`n== $texto" -ForegroundColor Cyan }
function Stop-ConError($texto) { Write-Host "`nERROR: $texto" -ForegroundColor Red; exit 1 }

function Get-ValorEnv($nombre) {
    $linea = Get-Content .env -Encoding UTF8 | Where-Object { $_ -match "^\s*$nombre\s*=" } | Select-Object -First 1
    if ($linea) { return ($linea -split '=', 2)[1].Trim() }
    return ''
}

function Set-ValorEnv($nombre, $valor) {
    $lineas = @(Get-Content .env -Encoding UTF8)
    if ($lineas -match "^\s*$nombre\s*=") { $lineas = $lineas -replace "^\s*$nombre\s*=.*", "$nombre=$valor" }
    else { $lineas += "$nombre=$valor" }
    [IO.File]::WriteAllText((Join-Path $PSScriptRoot ".env"), (($lineas -join "`n") + "`n"))
}

function Test-Puerto($servidor, $puerto) {
    $cliente = New-Object Net.Sockets.TcpClient
    try { return ($cliente.ConnectAsync($servidor, [int]$puerto).Wait(4000) -and $cliente.Connected) }
    catch { return $false }
    finally { $cliente.Close() }
}

if ($Parar) {
    # El compose exige estas variables aunque solo sea para pararlo: si faltan en el .env, valen de relleno
    foreach ($v in "OWM_API_KEY", "API_URL", "KAFKA_BROKER") {
        if (-not ((Test-Path .env) -and (Get-ValorEnv $v))) { Set-Item "env:$v" "parar" }
    }
    docker compose -f $COMPOSE down
    if ($LASTEXITCODE -ne 0) { Stop-ConError "No se pudo parar (mensaje arriba)." }
    Write-Host "FO y WM_W parados."
    exit 0
}

Write-Paso "1/4 .env"
if (-not (Test-Path .env)) { Copy-Item .env.example .env; Write-Host "Creado a partir de .env.example" }
if ($OwmKey) { Set-ValorEnv "OWM_API_KEY" $OwmKey.Trim() }
if (-not (Get-ValorEnv "OWM_API_KEY")) {
    $clave = (Read-Host "Clave de OpenWeather (OWM_API_KEY) para WM_W").Trim()
    if (-not $clave) { Stop-ConError "Sin OWM_API_KEY WM_W no arranca." }
    Set-ValorEnv "OWM_API_KEY" $clave
}
$kafka = Get-ValorEnv "KAFKA_BROKER"; $api = Get-ValorEnv "API_URL"
if ($kafka -notmatch '^[^:]+:\d+$') { Stop-ConError "KAFKA_BROKER mal en el .env (debe ser <IP>:<puerto>): '$kafka'" }
if ($api -notmatch '^https?://[^:/]+:\d+/?$') { Stop-ConError "API_URL mal en el .env (debe ser http://<IP>:<puerto>): '$api'" }
Write-Host "KAFKA_BROKER=$kafka   API_URL=$api   OWM_API_KEY=(puesta)"

Write-Paso "2/4 Conexión con la EC2"
$destinos = @($kafka, ($api -replace '^https?://', '').TrimEnd('/'))
$malos = @()
foreach ($d in $destinos) {
    $ip, $puerto = $d -split ':'
    if (Test-Puerto $ip $puerto) { Write-Host "  $d  OK" -ForegroundColor Green }
    else { Write-Host "  $d  NO RESPONDE" -ForegroundColor Red; $malos += $d }
}
if ($malos) {
    Stop-ConError ("Sin conexión con la EC2. ¿Está el laboratorio de AWS arrancado y la IP del .env es la de " +
        "ahora? Si la IP ha cambiado: en la EC2 'bash deploy/deploy_ec2.sh' y cambiar la IP en .env.example y .env.")
}

if ((Get-ValorEnv "KAFKA_PROTOCOLO") -eq "SSL") {
    # Kafka cifrado (extra opcional): los FO se fían solo del certificado de la EC2 (el de WM_Registry)
    Write-Host "`nKAFKA_PROTOCOLO=SSL: descargando el certificado de la EC2 (WM_Registry\cert.pem)"
    $registry = Get-ValorEnv "REGISTRY"
    if ($registry -notmatch '^[^:]+:\d+$') { Stop-ConError "Con SSL hace falta REGISTRY=<IP>:8443 en el .env" }
    $ipReg, $puertoReg = $registry -split ':'
    $errores = @{ ssl = $null }
    try {
        $tcp = New-Object Net.Sockets.TcpClient($ipReg, [int]$puertoReg)
        $ssl = New-Object Net.Security.SslStream($tcp.GetStream(), $false, { param($s, $c, $ch, $e) $errores.ssl = $e; $true })
        $ssl.AuthenticateAsClient($ipReg)
        $cert = New-Object Security.Cryptography.X509Certificates.X509Certificate2($ssl.RemoteCertificate)
        $tcp.Close()
    } catch { Stop-ConError "No se pudo leer el certificado de $registry : $($_.Exception.Message)" }
    if ($errores.ssl -band [Net.Security.SslPolicyErrors]::RemoteCertificateNameMismatch) {
        Stop-ConError "El certificado no es de $ipReg. En la EC2: 'bash deploy/deploy_ec2.sh' (lo rehace con la IP actual)."
    }
    $pem = "-----BEGIN CERTIFICATE-----`n" + [Convert]::ToBase64String($cert.RawData, 'InsertLineBreaks') + "`n-----END CERTIFICATE-----`n"
    [IO.File]::WriteAllText((Join-Path $PSScriptRoot "WM_Registry\cert.pem"), $pem.Replace("`r`n", "`n"))
    Write-Host "  guardado (huella $($cert.Thumbprint))" -ForegroundColor Green
}

Write-Paso "3/4 docker compose up (la primera vez tarda unos minutos)"
docker info *> $null
if ($LASTEXITCODE -ne 0) { Stop-ConError "Docker no responde: abre Docker Desktop, espera a que arranque y vuelve a lanzar el script." }
docker compose -f $COMPOSE up -d --build
if ($LASTEXITCODE -ne 0) { Stop-ConError "docker compose ha fallado (mira el mensaje de arriba)." }

Write-Paso "4/4 Esperando a que FO1 conecte con Kafka y vea a WM_Central"
$estado = $null
for ($i = 0; $i -lt 45 -and -not ($estado.kafka -and $estado.central); $i++) {
    Start-Sleep -Seconds 1
    try { $estado = Invoke-RestMethod "http://localhost:8300/api/estado" -TimeoutSec 2 } catch { $estado = $null }
}
if ($estado.kafka -and $estado.central) {
    Write-Host "  FO1 conectado a Kafka ($kafka) y WM_Central responde" -ForegroundColor Green
} else {
    Write-Host "  FO1 aún sin Kafka/Central. Últimas líneas: $((docker logs --tail 3 fo1 2>&1) -join ' | ')" -ForegroundColor Yellow
}

$ipEc2 = ($kafka -split ':')[0]
Write-Host "`nPantallas: FO1 http://localhost:8300 · FO2 :8301 · FO3 :8302 · FO4 :8303 · WM_W http://localhost:8400"
Write-Host "Panel de Central: http://${ipEc2}:8080      Front: http://$ipEc2"
Write-Host "Menú del operario: docker attach fo1      Clima: docker logs -f wm-pc1-wm_w-1   (salir de attach sin pararlo: Ctrl+P, Ctrl+Q)"
