#!/usr/bin/env bash
# deploy_ec2.sh: despliega (o actualiza) la parte cloud en la EC2:
#   Kafka + WM_Central + WM_Registry + API_Central + Front + SQLite
#
# Uso en la EC2, dentro del repo:   bash deploy/deploy_ec2.sh
# Lo mismo lo ejecuta GitHub Actions por SSH (.github/workflows/deploy.yml): CI/CD GitHub -> AWS.
#
# Pasos: 1) git pull   2) PUBLIC_IP en .env   3) certificado de Registry   4) docker compose up   5) estado
set -euo pipefail

cd "$(dirname "$0")/.."
COMPOSE="docker compose -f docker-compose.cloud.yml"

echo "== 1/5 Código: git pull"
git pull --ff-only

echo "== 2/5 IP pública de esta EC2"
# Servicio de metadatos de AWS (IMDSv2): solo responde desde dentro de la propia EC2.
# En el Learner Lab la IP pública CAMBIA cada vez que se arranca el laboratorio: por eso se lee
# aquí en cada despliegue en vez de dejarla escrita a mano.
TOKEN=$(curl -s -m 3 -X PUT "http://169.254.169.254/latest/api/token" \
        -H "X-aws-ec2-metadata-token-ttl-seconds: 60" || true)
IP=$(curl -s -m 3 -H "X-aws-ec2-metadata-token: $TOKEN" \
        "http://169.254.169.254/latest/meta-data/public-ipv4" || true)
touch .env
if [[ "$IP" =~ ^[0-9]+\.[0-9]+\.[0-9]+\.[0-9]+$ ]]; then
  if grep -q '^PUBLIC_IP=' .env; then
    sed -i "s/^PUBLIC_IP=.*/PUBLIC_IP=$IP/" .env
  else
    echo "PUBLIC_IP=$IP" >> .env
  fi
  echo "PUBLIC_IP=$IP"
else
  echo "No se pudo leer la IP de los metadatos; se usa la del .env:"
  grep '^PUBLIC_IP=' .env || { echo "ERROR: falta PUBLIC_IP en .env"; exit 1; }
fi

echo "== 3/5 Certificado HTTPS de WM_Registry"
# Autofirmado y con la IP pública dentro (subjectAltName): el Monitor comprueba que el certificado
# es del host al que se conecta. Si la IP de la EC2 cambia, se crea otro y hay que volver a copiar
# WM_Registry/cert.pem a los PCs de las WS (docs/DESPLIEGUE_AWS.md, C2). key.pem no sale de aquí.
IP_CERT=$(grep '^PUBLIC_IP=' .env | cut -d= -f2)
if [ -f WM_Registry/cert.pem ] && [ -f WM_Registry/key.pem ] \
   && openssl x509 -in WM_Registry/cert.pem -noout -checkip "$IP_CERT" | grep -q "does match"; then
  echo "El certificado ya es de $IP_CERT"
else
  openssl req -x509 -newkey rsa:2048 -nodes -days 365 \
    -keyout WM_Registry/key.pem -out WM_Registry/cert.pem \
    -subj "/CN=$IP_CERT" -addext "subjectAltName=IP:$IP_CERT"
  chmod 644 WM_Registry/key.pem   # el contenedor la lee (está en .gitignore y .dockerignore)
  echo "Certificado NUEVO para $IP_CERT: copia WM_Registry/cert.pem a los PCs de las WS"
fi

echo "== 4/5 docker compose up -d --build"
$COMPOSE up -d --build

echo "== 5/5 Estado"
sleep 5
$COMPOSE ps
IP_FINAL=$(grep '^PUBLIC_IP=' .env | cut -d= -f2 || true)
leer() { grep "^$1=" .env | cut -d= -f2 || true; }
PUERTO_PANEL=$(leer PANEL_PORT); PUERTO_FRONT=$(leer FRONT_PORT); PUERTO_KAFKA=$(leer KAFKA_PORT)
PUERTO_CENTRAL=$(leer CENTRAL_PORT); PUERTO_API=$(leer API_PORT); PUERTO_REGISTRY=$(leer REGISTRY_PORT)
echo
echo "Panel de Central:   http://$IP_FINAL:${PUERTO_PANEL:-8080}"
echo "Front:              http://$IP_FINAL:${PUERTO_FRONT:-3000}"
echo "Para los PCs del laboratorio (.env):  KAFKA_BROKER=$IP_FINAL:${PUERTO_KAFKA:-9092}   CENTRAL=$IP_FINAL:${PUERTO_CENTRAL:-5050}"
echo "                                      REGISTRY=$IP_FINAL:${PUERTO_REGISTRY:-8443}   API_URL=http://$IP_FINAL:${PUERTO_API:-5000}"
