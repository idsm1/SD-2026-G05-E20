FROM node:22-alpine
WORKDIR /app
COPY . .
# La dirección de API_Central se pasa al arrancar: -e API_CENTRAL=http://<IP>:8000
ENV PUERTO=8080 \
    API_CENTRAL=http://localhost:8000
EXPOSE 8080
CMD ["node", "servidor.js"]