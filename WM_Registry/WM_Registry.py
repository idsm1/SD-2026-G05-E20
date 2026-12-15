"""
WM_Registry - Registro de estaciones de riego (API REST por HTTPS).

Uso:  python WM_Registry.py [puerto]
      python WM_Registry.py 8443

Las estaciones (desde el menú de WM_WS_M) se dan de alta o de baja aquí. Al darse de alta
reciben un TOKEN caducable: es la credencial con la que después se autentican en WM_Central.
Una estación que no se ha dado de alta aquí no puede autenticarse en Central.

SEGURIDAD
  - Todo va por HTTPS (TLS) con un certificado autofirmado que se crea solo la primera vez:
    el ID, la ubicación y el token nunca viajan en claro.
  - Para usar la API hay que enviar la clave de la API en la cabecera  X-API-Key.
    La clave NO está en el código: se lee de la variable de entorno WM_REGISTRY_KEY o,
    si no existe, se genera la primera vez y se guarda en registry_api_key.txt (junto a la
    base de datos). Se muestra al arrancar para copiarla a las estaciones (o a Postman).
  - Del token solo se guarda su resumen SHA-256 en la base de datos.
  - Cada alta, baja o intento fallido queda en la tabla de auditoría (con la IP).

Comparte la base de datos con WM_Central y API_Central (variable de entorno WM_BD).

ENDPOINTS (todos con la cabecera X-API-Key)
  PUT    /api/estaciones/<ID>   alta (o renovación del token)   cuerpo: {"ubicacion": "..."}
                                 -> 201 {"id", "ubicacion", "token", "caduca"}
  GET    /api/estaciones        lista de estaciones registradas (sin tokens)
  GET    /api/estaciones/<ID>   datos de una estación (sin token)
  DELETE /api/estaciones/<ID>   baja (se borran la estación, su token y su clave de cifrado)

Ejemplo con curl:
  curl -k -X PUT https://IP:8443/api/estaciones/WS-01 -H "X-API-Key: <clave>" \\
       -H "Content-Type: application/json" -d '{"ubicacion": "River Park"}'
"""

import hmac
import os
import re
import secrets
import sys
import time
from datetime import datetime

from flask import Flask, jsonify, request

# En local, Central, la API y el Registry tienen que usar la MISMA base de datos
os.environ.setdefault("WM_BD", os.path.join("..", "WM_Central", "watermanagement.db"))

import bd
import seguridad

PUERTO = int(sys.argv[1]) if len(sys.argv) > 1 else 8443
CARPETA_DATOS = os.path.dirname(os.path.abspath(bd.RUTA_BD))   # junto a la base de datos
HORAS_TOKEN = float(os.environ.get("WM_TOKEN_HORAS", "24"))    # validez del token
PATRON_ID = re.compile(r'^WS-\d+$')

app = Flask(__name__)
API_KEY = ""


def log(texto):
    print(f"[{datetime.now().strftime('%H:%M:%S')}] {texto}", flush=True)


def auditar(quien, accion, descripcion):
    """Guarda el evento en la auditoría (con la IP de quien hace la petición)."""
    try:
        bd.guardar_auditoria(quien, request.remote_addr, accion, descripcion)
    except Exception as e:
        log(f"[AUDITORIA] No se ha podido guardar ({e})")
    log(f"[{accion}] {quien} desde {request.remote_addr}: {descripcion}")


def cargar_api_key():
    """La clave de la API: de la variable de entorno, del fichero, o se crea una nueva."""
    clave = os.environ.get("WM_REGISTRY_KEY", "").strip()
    if clave:
        return clave
    ruta = os.path.join(CARPETA_DATOS, "registry_api_key.txt")
    if os.path.exists(ruta):
        with open(ruta, encoding="utf-8") as f:
            clave = f.read().strip()
    if not clave:
        clave = secrets.token_urlsafe(24)
        with open(ruta, "w", encoding="utf-8") as f:
            f.write(clave)
        os.chmod(ruta, 0o600)
    return clave


# ------------------------------------------------------------------ AYUDAS

@app.before_request
def comprobar_api_key():
    """Todas las peticiones tienen que traer la clave de la API."""
    recibida = request.headers.get("X-API-Key", "")
    if not hmac.compare_digest(recibida, API_KEY):
        ws = request.view_args.get("ws", "-") if request.view_args else "-"
        auditar(ws.upper(), "REGISTRY_ACCESO_DENEGADO",
                f"{request.method} {request.path} con una clave de API incorrecta")
        return jsonify({"error": "No autorizado: falta la cabecera X-API-Key o no es correcta"}), 401
    return None


@app.errorhandler(Exception)
def error_interno(e):
    codigo = getattr(e, "code", 500)
    return jsonify({"error": str(e)}), codigo if isinstance(codigo, int) else 500


def datos_estacion(ws, credenciales, ubicaciones):
    cred = credenciales.get(ws)
    return {"id": ws, "ubicacion": ubicaciones.get(ws), "registrada": cred is not None,
            "token_caduca": cred["caduca"] if cred else None,
            "token_caducado": cred["caducado"] if cred else None}


# ---------------------------------------------------------------- ENDPOINTS

@app.put("/api/estaciones/<ws>")
def alta(ws):
    """Alta de una estación (o renovación del token si ya estaba)."""
    ws = ws.upper()
    datos = request.get_json(silent=True) or {}
    ubicacion = str(datos.get("ubicacion", "")).strip()
    if not PATRON_ID.match(ws):
        auditar(ws, "ALTA_FALLIDA", "ID no valido (formato WS-<numero>)")
        return jsonify({"error": "ID no valido. Formato: WS-<numero>"}), 400
    if not ubicacion or "#" in ubicacion:
        auditar(ws, "ALTA_FALLIDA", "Falta la ubicacion o contiene '#'")
        return jsonify({"error": "Falta la ubicacion (y no puede contener '#')"}), 400

    nueva = ws not in bd.cargar_credenciales()      # no tenía token: es un alta
    token = secrets.token_urlsafe(32)              # 256 bits aleatorios
    caduca = time.time() + HORAS_TOKEN * 3600
    bd.guardar_estacion(ws, ubicacion)
    bd.guardar_credencial(ws, token, caduca)
    caduca_txt = datetime.fromtimestamp(caduca).strftime("%Y-%m-%d %H:%M:%S")
    auditar(ws, "ALTA" if nueva else "RENOVACION_TOKEN",
            f"Ubicacion: {ubicacion}. Token valido hasta {caduca_txt}")
    return jsonify({"id": ws, "ubicacion": ubicacion, "token": token, "caduca": caduca_txt}), 201


@app.delete("/api/estaciones/<ws>")
def baja(ws):
    ws = ws.upper()
    if not bd.existe_estacion(ws):
        return jsonify({"error": f"La estacion {ws} no existe"}), 404
    bd.borrar_estacion(ws)
    auditar(ws, "BAJA", "Estacion dada de baja: se borran su token y su clave de cifrado")
    return jsonify({"ok": True, "id": ws})


@app.get("/api/estaciones")
def listar():
    credenciales = bd.cargar_credenciales()
    ubicaciones = {id_ws: ubic for id_ws, ubic, _ in bd.cargar_estaciones()}
    return jsonify([datos_estacion(ws, credenciales, ubicaciones) for ws in sorted(ubicaciones)])


@app.get("/api/estaciones/<ws>")
def consultar(ws):
    ws = ws.upper()
    ubicaciones = {id_ws: ubic for id_ws, ubic, _ in bd.cargar_estaciones()}
    if ws not in ubicaciones:
        return jsonify({"error": f"La estacion {ws} no existe"}), 404
    return jsonify(datos_estacion(ws, bd.cargar_credenciales(), ubicaciones))


# ------------------------------------------------------------------ MAIN

if __name__ == "__main__":
    bd.crear_tablas()
    API_KEY = cargar_api_key()
    contexto = seguridad.contexto_servidor(CARPETA_DATOS, "registry")
    log(f"[WM_Registry] HTTPS en el puerto {PUERTO} (BD: {bd.RUTA_BD})")
    log(f"[WM_Registry] Clave de la API (cabecera X-API-Key): {API_KEY}")
    log(f"[WM_Registry] Los tokens caducan a las {HORAS_TOKEN:g} h")
    app.run(host="0.0.0.0", port=PUERTO, ssl_context=contexto, threaded=True)
