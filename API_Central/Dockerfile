FROM python:3.13-slim

WORKDIR /app
ENV PYTHONUNBUFFERED=1 \
    WM_BD=/data/watermanagement.db

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY . .

# Comparte la base de datos con WM_Central: hay que montar el MISMO volumen en /data
VOLUME /data
EXPOSE 8000

ENTRYPOINT ["python", "API_Central.py"]
CMD ["8000", "localhost:9092"]
