FROM python:3.13-slim

WORKDIR /app
ENV PYTHONUNBUFFERED=1

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY . .

# La API key NO va en la imagen: se pasa con -e OPENWEATHER_API_KEY=... o desde el menú
ENTRYPOINT ["python", "WM_W.py"]
CMD ["http://localhost:8000"]
