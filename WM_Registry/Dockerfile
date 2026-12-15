FROM python:3.13-slim

WORKDIR /app
ENV PYTHONUNBUFFERED=1 \
    WM_BD=/data/watermanagement.db

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY . .

# Comparte la base de datos con WM_Central y API_Central: hay que montar el MISMO volumen en /data.
# En /data se guardan también su certificado TLS y la clave de la API (si no se pasa WM_REGISTRY_KEY).
VOLUME /data
EXPOSE 8443

ENTRYPOINT ["python", "WM_Registry.py"]
CMD ["8443"]
