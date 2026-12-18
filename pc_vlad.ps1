# pc_vlad.ps1: PC 2 del laboratorio (Vlad): las Watering Stations WS1–WS4 con Docker
#
# Uso (PowerShell en la raíz del repo, con Docker Desktop abierto):
#   powershell -ExecutionPolicy Bypass -File .\pc_vlad.ps1
#   powershell -ExecutionPolicy Bypass -File .\pc_vlad.ps1 -Reregistrar   # credenciales nuevas para todas
#   powershell -ExecutionPolicy Bypass -File .\pc_vlad.ps1 -Parar         # al terminar
#
# Hace, en orden (se puede repetir: lo ya hecho no se rehace):
#   1. .env: lo copia de .env.example si no existe (allí ya están la IP y los puertos de la EC2)
#   2. Comprueba que se llega a Kafka, Central y Registry de la EC2
#   3. Descarga el certificado de WM_Registry (WM_Registry/cert.pem) y comprueba que es de esa IP
#   4. docker compose -f docker-compose.ws.yml up -d --build
#   5. Registra en Registry las WS que aún no tienen credenciales (volúmenes wsN_cred)
#   6. Espera a que Central las acepte y enseña el estado y las pantallas
param(
    [switch]$Reregistrar,
    [switch]$Parar
)
# Sin "Stop": en PowerShell 5.1 convertiría en excepción cualquier aviso de docker por stderr.
Set-Location $PSScriptRoot
$COMPOSE = "docker-compose.ws.yml"
$ESTACIONES = @(
    @{ Id = "WS1"; Lugar = "Parque Norte" },
    @{ Id = "WS2"; Lugar = "Parque Sur" },
    @{ Id = "WS3"; Lugar = "Parque Este" },
    @{ Id = "WS4"; Lugar = "Parque Oeste" }
)

function Write-Paso($texto) { Write-Host "`n== $texto" -ForegroundColor Cyan }
function Stop-ConError($texto) { Write-Host "`nERROR: $texto" -ForegroundColor Red; exit 1 }

function Get-ValorEnv($nombre) {
    $linea = Get-Content .env -Encoding UTF8 | Where-Object { $_ -match "^\s*$nombre\s*=" } | Select-Object -First 1
    if ($linea) { return ($linea -split '=', 2)[1].Trim() }
    return ''
}

function Test-Puerto($servidor, $puerto) {
    $cliente = New-Object Net.Sockets.TcpClient
    try { return ($cliente.ConnectAsync($servidor, [int]$puerto).Wait(4000) -and $cliente.Connected) }
    catch { return $false }
    finally { $cliente.Close() }
}

if ($Parar) {
    # El compose exige estas variables aunque solo sea para pararlo: si faltan en el .env, valen de relleno
    foreach ($v in "CENTRAL", "KAFKA_BROKER") {
        if (-not ((Test-Path .env) -and (Get-ValorEnv $v))) { Set-Item "env:$v" "parar:0" }
    }
    docker compose -f $COMPOSE down
    if ($LASTEXITCODE -ne 0) { Stop-ConError "No se pudo parar (mensaje arriba)." }
    Write-Host "WS paradas. Las credenciales se conservan (volúmenes wsN_cred)."
    exit 0
}

Write-Paso "1/6 .env"
if (-not (Test-Path .env)) { Copy-Item .env.example .env; Write-Host "Creado a partir de .env.example" }
$kafka = Get-ValorEnv "KAFKA_BROKER"; $central = Get-ValorEnv "CENTRAL"; $registry = Get-ValorEnv "REGISTRY"
foreach ($v in @(@("KAFKA_BROKER", $kafka), @("CENTRAL", $central), @("REGISTRY", $registry))) {
    if ($v[1] -notmatch '^[^:]+:\d+$') { Stop-ConError "$($v[0]) mal en el .env (debe ser <IP>:<puerto>): '$($v[1])'" }
}
Write-Host "KAFKA_BROKER=$kafka   CENTRAL=$central   REGISTRY=$registry"

Write-Paso "2/6 Conexión con la EC2"
$malos = @()
foreach ($d in @($kafka, $central, $registry)) {
    $ip, $puerto = $d -split ':'
    if (Test-Puerto $ip $puerto) { Write-Host "  $d  OK" -ForegroundColor Green }
    else { Write-Host "  $d  NO RESPONDE" -ForegroundColor Red; $malos += $d }
}
if ($malos) {
    Stop-ConError ("Sin conexión con la EC2. ¿Está el laboratorio de AWS arrancado y la IP del .env es la de " +
        "ahora? Si la IP ha cambiado: en la EC2 'bash deploy/deploy_ec2.sh' y cambiar la IP en .env.example y .env.")
}

Write-Paso "3/6 Certificado de WM_Registry"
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
    Stop-ConError "El certificado de Registry no es de $ipReg. En la EC2: 'bash deploy/deploy_ec2.sh' (lo rehace con la IP actual)."
}
$pem = "-----BEGIN CERTIFICATE-----`n" + [Convert]::ToBase64String($cert.RawData, 'InsertLineBreaks') + "`n-----END CERTIFICATE-----`n"
[IO.File]::WriteAllText((Join-Path $PSScriptRoot "WM_Registry\cert.pem"), $pem.Replace("`r`n", "`n"))
Write-Host "WM_Registry\cert.pem guardado (huella $($cert.Thumbprint), válido hasta $($cert.NotAfter.ToString('dd/MM/yyyy')))"

Write-Paso "4/6 docker compose up (la primera vez tarda unos minutos)"
docker info *> $null
if ($LASTEXITCODE -ne 0) { Stop-ConError "Docker no responde: abre Docker Desktop, espera a que arranque y vuelve a lanzar el script." }
docker compose -f $COMPOSE up -d --build
if ($LASTEXITCODE -ne 0) { Stop-ConError "docker compose ha fallado (mira el mensaje de arriba)." }

Write-Paso "5/6 Registro de las WS en WM_Registry"
$fallos = 0
foreach ($ws in $ESTACIONES) {
    $contenedor = $ws.Id.ToLower() + "_m"
    $argumentos = @("exec", $contenedor, "python", "-m", "WM_WS.monitor_registry", $ws.Id, $ws.Lugar)
    if ($Reregistrar) { $argumentos += "--forzar" }
    $salida = & docker @argumentos 2>&1
    if ($LASTEXITCODE -eq 0) { Write-Host "  $salida" -ForegroundColor Green }
    else { Write-Host "  $salida" -ForegroundColor Red; $fallos++ }
}
if ($fallos) { Stop-ConError "$fallos WS sin registrar (mensaje arriba). Arreglarlo y volver a lanzar el script." }

Write-Paso "6/6 Esperando a que WM_Central acepte las WS"
$api = (Get-ValorEnv "API_URL").TrimEnd('/')
$pendientes = $ESTACIONES | ForEach-Object { $_.Id }
for ($i = 0; $i -lt 20 -and $pendientes; $i++) {
    Start-Sleep -Seconds 1
    try {
        $estado = Invoke-RestMethod "$api/api/ws" -TimeoutSec 4
        $pendientes = $pendientes | Where-Object { $id = $_; ($estado | Where-Object { $_.id -eq $id }).estado -eq "DESCONECTADA" }
    } catch {
        $pendientes = $pendientes | Where-Object { -not ((docker logs --tail 30 ($_.ToLower() + "_m") 2>&1) -match "autenticada en WM_Central") }
    }
}
foreach ($ws in $ESTACIONES) {
    $n = [int]($ws.Id -replace '\D', '')
    if ($pendientes -contains $ws.Id) {
        $ultimo = (docker logs --tail 3 ($ws.Id.ToLower() + "_m") 2>&1) -join ' | '
        Write-Host ("  {0}  SIN CONECTAR  -> {1}" -f $ws.Id, $ultimo) -ForegroundColor Red
    } else {
        Write-Host ("  {0}  en Central    Monitor http://localhost:{1}   Engine http://localhost:{2}" -f $ws.Id, (8099 + $n), (8199 + $n)) -ForegroundColor Green
    }
}
if ($pendientes) {
    Write-Host "`nSi pone CREDENCIALES: '.\pc_vlad.ps1 -Reregistrar'. Si pone 'ya conectada': hay otro Monitor de esa WS en otro PC." -ForegroundColor Yellow
}

$ipEc2 = ($central -split ':')[0]
Write-Host "`nPanel de Central: http://${ipEc2}:8080      Front: http://$ipEc2"
Write-Host "Menú del Engine:  docker attach ws1_e      Menú del Monitor: docker attach ws1_m   (salir sin pararlo: Ctrl+P, Ctrl+Q)"
