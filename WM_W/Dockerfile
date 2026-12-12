FROM python:3.12-slim

ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1 WEB_PORT=8400
WORKDIR /app
COPY WM_W ./WM_W
COPY common ./common
COPY ui ./ui
COPY WM_W/ciudades.json /data/ciudades.json

EXPOSE 8400
CMD ["python", "-m", "WM_W.WM_W", "--ciudades", "/data/ciudades.json"]
