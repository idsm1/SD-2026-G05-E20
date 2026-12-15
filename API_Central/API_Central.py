"""
API_Central - API REST de WM_Central (Flask).

Uso:  python API_Central.py <puerto> <ip_broker:puerto_broker>
      python API_Central.py 8000 localhost:9092

Es un módulo APARTE de WM_Central: si la API se cae, Central y los riegos siguen funcionando.
Comparte con Central la base de datos SQLite (mismo fichero, variable de entorno WM_BD):
  - Central escribe cada segundo el estado de las estaciones (tabla estado_actual) y sus
    mensajes (tabla mensajes).
  - La API lo lee para el Front, y guarda en la tabla clima lo que le manda WM_W.
  - Cuando una alerta de clima empieza o se cancela, la API se lo pasa a Central por Kafka
    (topic wm.clima). Si Central está caída, el aviso se queda en Kafka hasta que vuelva.

Endpoints:
  GET    /api/estado               todo junto (lo que usa el Front para pintar el panel)
  GET    /api/estaciones           estado de todas las estaciones
  GET    /api/estaciones/<ws>      estado de una estación
  GET    /api/riegos               riegos en curso
  GET    /api/riegos/historial     últimos riegos terminados
  GET    /api/operarios            operarios dados de alta
  GET    /api/clima                clima y alertas de todas las estaciones
  GET    /api/clima/<ws>           clima de una estación
  PUT    /api/clima/<ws>           WM_W informa del clima de una estación
  DELETE /api/clima/<ws>           borra el clima de una estación (y cancela su alerta)
  GET    /api/mensajes             últimos mensajes de Central, WM_W y la API

Respuestas en JSON. Códigos: 200 bien, 400 datos mal enviados, 404 no existe,
503 algo de lo que depende no está disponible (Kafka, base de datos).
"""

import hmac
import os
import secrets
import sys
import threading
import time
from datetime import datetime

from flask import Flask, jsonify, request

# En local, Central y la API tienen que usar la MISMA base de datos: si no se indica otra con WM_BD, usamos la de la carpeta de Central
os.environ.setdefault("WM_BD", os.path.join("..", "WM_Central", "watermanagement.db"))

import bd
from config import TOPIC_CLIMA, TOPIC_COMANDOS, crear_topics, crear_productor

PUERTO = int(sys.argv[1]) if len(sys.argv) > 1 else 8000
BROKER = sys.argv[2] if len(sys.argv) > 2 else "localhost:9092"
CENTRAL_CALLADA = 5         # s sin que Central actualice su estado -> la damos por caída

CARPETA_DATOS = os.path.dirname(os.path.abspath(bd.RUTA_BD))
ADMIN_KEY = ""              # clave de administrador para las acciones (se carga al arrancar)

app = Flask(__name__)
productor = None
lock_kafka = threading.Lock()


def log(texto):
    print(f"[{datetime.now().strftime('%H:%M:%S')}] {texto}", flush=True)


# ------------------------------------------------------------------- KAFKA

def publicar_clima(mensaje , topic=TOPIC_CLIMA):
    """Envía un aviso de clima a Central por Kafka. Devuelve True si Kafka lo ha guardado.
    Si Kafka no está, lo intenta conectar otra vez (así se recupera solo)."""
    global productor
    with lock_kafka:
        try:
            if productor is None:
                crear_topics(BROKER)
                productor = crear_productor(BROKER)
                log(f"[KAFKA] Conectado al broker {BROKER}")
            productor.send(topic, key=mensaje["ws"], value=mensaje)
            productor.flush(timeout=5)
            return True
        except Exception as e:
            log(f"[KAFKA] No se ha podido avisar a Central ({e})")
            productor = None
            return False


# ----------------------------------------------------------------- AYUDAS

@app.after_request
def permitir_cors(respuesta):
    """El Front se sirve desde otra dirección: el navegador solo le deja leer la API
    si la API dice que se permite (CORS)."""
    respuesta.headers["Access-Control-Allow-Origin"] = "*"
    respuesta.headers["Access-Control-Allow-Methods"] = "GET, POST, PUT, DELETE, OPTIONS"
    respuesta.headers["Access-Control-Allow-Headers"] = "Content-Type, X-Admin-Key"
    return respuesta


@app.errorhandler(Exception)
def error_interno(e):
    """Cualquier fallo (p. ej. la BD bloqueada) se devuelve como JSON, sin tirar la API."""
    codigo = getattr(e, "code", 503)
    return jsonify({"error": str(e)}), codigo if isinstance(codigo, int) else 503


def central_activa(estaciones):
    """Central guarda su estado cada segundo: si lleva más de CENTRAL_CALLADA s sin
    hacerlo, es que está caída."""
    if not estaciones:
        return False
    ultima = max(e["actualizado"] for e in estaciones)
    segundos = (datetime.now() - datetime.strptime(ultima, "%Y-%m-%d %H:%M:%S")).total_seconds()
    return segundos <= CENTRAL_CALLADA


def estaciones_con_clima():
    """Estado de cada estación junto con su clima."""
    clima = {c["ws"]: c for c in bd.cargar_clima()}
    credenciales = bd.cargar_credenciales()
    con_clave = bd.estaciones_con_clave()
    lista = []
    for e in bd.cargar_estado_actual():
        e["bloqueada"] = bool(e["bloqueada"])
        e["alerta_clima"] = bool(e["alerta_clima"])
        e["revocada"] = bool(e.get("revocada"))
        e["clima"] = clima.get(e["ws"])
        e["registro"] = credenciales.get(e["ws"])          # None = no registrada
        if e["revocada"]:
            e["clave"] = "REVOCADA"
        elif e["ws"] in con_clave:
            e["clave"] = f"activa desde {con_clave[e['ws']]}"
        else:
            e["clave"] = None
        lista.append(e)
    return lista


# ------------------------------------------------------------- ENDPOINTS GET

@app.get("/api/estado")
def ver_estado():
    estaciones = estaciones_con_clima()
    activa = central_activa(estaciones)
    return jsonify({
        "central_activa": activa,
        "aviso": None if activa else "WM_Central no responde: los datos pueden estar desactualizados",
        "estaciones": estaciones,
        "riegos_en_curso": [e for e in estaciones if e["estado"] == "REGANDO"],
        "operarios": bd.cargar_operarios_detalle(),
        "clima": bd.cargar_clima(),
        "mensajes": bd.cargar_mensajes(30),
        "auditoria": bd.cargar_auditoria(40),
        "hora": datetime.now().strftime("%H:%M:%S"),
    })


@app.get("/api/estaciones")
def ver_estaciones():
    return jsonify(estaciones_con_clima())


@app.get("/api/estaciones/<ws>")
def ver_estacion(ws):
    for e in estaciones_con_clima():
        if e["ws"] == ws.upper():
            return jsonify(e)
    return jsonify({"error": f"La estacion {ws} no existe"}), 404


@app.get("/api/riegos")
def ver_riegos_en_curso():
    return jsonify([e for e in bd.cargar_estado_actual() if e["estado"] == "REGANDO"])


@app.get("/api/riegos/historial")
def ver_historial():
    limite = request.args.get("limite", default=20, type=int)
    return jsonify(bd.cargar_riegos(limite))


@app.get("/api/operarios")
def ver_operarios():
    return jsonify(bd.cargar_operarios_detalle())


@app.get("/api/clima")
def ver_clima():
    return jsonify(bd.cargar_clima())


@app.get("/api/clima/<ws>")
def ver_clima_ws(ws):
    clima = bd.cargar_clima_ws(ws.upper())
    if clima is None:
        return jsonify({"error": f"No hay datos de clima de {ws}"}), 404
    return jsonify(clima)


@app.get("/api/mensajes")
def ver_mensajes():
    limite = request.args.get("limite", default=50, type=int)
    return jsonify(bd.cargar_mensajes(limite))

@app.get("/api/auditoria")
def ver_auditoria():
    limite = request.args.get("limite", default=100, type=int)
    return jsonify(bd.cargar_auditoria(limite))


# ------------------------------------------------- ACCIONES (BOTONES DEL FRONT)

def cargar_admin_key():
    """La clave de administrador: variable de entorno WM_ADMIN_KEY, o el fichero
    admin_key.txt junto a la base de datos (se crea la primera vez). No está en el código."""
    clave = os.environ.get("WM_ADMIN_KEY", "").strip()
    if clave:
        return clave
    ruta = os.path.join(CARPETA_DATOS, "admin_key.txt")
    if os.path.exists(ruta):
        with open(ruta, encoding="utf-8") as f:
            clave = f.read().strip()
    if not clave:
        clave = secrets.token_urlsafe(12)
        with open(ruta, "w", encoding="utf-8") as f:
            f.write(clave)
        os.chmod(ruta, 0o600)
    return clave


def admin_correcto():
    recibida = request.headers.get("X-Admin-Key", "")
    return bool(recibida) and hmac.compare_digest(recibida, ADMIN_KEY)


def ordenar(accion, ws, **extra):
    """Comprueba la clave y la estación y le pasa la orden a Central por Kafka."""
    ws = ws.upper()
    ip = request.remote_addr
    if not admin_correcto():
        bd.guardar_auditoria("Front", ip, "ACCION_NO_AUTORIZADA", f"{accion} {ws} con una clave de administrador incorrecta")
        return jsonify({"error": "Clave de administrador incorrecta"}), 401
    estaciones = bd.cargar_estado_actual()
    if ws != "TODAS" and ws not in {e["ws"] for e in estaciones}:
        return jsonify({"error": f"La estacion {ws} no existe"}), 404
    if not central_activa(estaciones):
        return jsonify({"error": "WM_Central no responde: no se puede enviar la orden"}), 503
    orden = {"accion": accion, "ws": "todas" if ws == "TODAS" else ws, "ip": ip,
             "hora": time.time(), **extra}
    if not publicar_clima(orden, topic=TOPIC_COMANDOS):
        return jsonify({"error": "Kafka no disponible: no se puede enviar la orden"}), 503
    log(f"[FRONT] {ip}: {accion} {orden['ws']}")
    return jsonify({"ok": True, "mensaje": f"Orden enviada a WM_Central: {accion} {orden['ws']}"}), 202


@app.get("/api/admin")
def comprobar_admin():
    if not admin_correcto():
        bd.guardar_auditoria("Front", request.remote_addr, "ACCESO_ADMIN_FALLIDO", "Clave de administrador incorrecta")
        return jsonify({"error": "Clave de administrador incorrecta"}), 401
    return jsonify({"ok": True})


@app.post("/api/estaciones/<ws>/riego")
def accion_riego(ws):
    datos = request.get_json(silent=True) or {}
    try:
        duracion = int(datos.get("duracion", 0))
    except (TypeError, ValueError):
        duracion = 0
    if duracion <= 0 or duracion > 3600:
        return jsonify({"error": "La duracion tiene que estar entre 1 y 3600 segundos"}), 400
    return ordenar("riego", ws, duracion=duracion)


@app.put("/api/estaciones/<ws>/parar")
def accion_parar(ws):
    return ordenar("parar", ws)


@app.put("/api/estaciones/<ws>/reanudar")
def accion_reanudar(ws):
    return ordenar("reanudar", ws)


@app.put("/api/estaciones/<ws>/cortar")
def accion_cortar(ws):
    if ws.upper() == "TODAS":
        return jsonify({"error": "Cortar el riego es de una estacion concreta"}), 400
    return ordenar("cortar", ws)


@app.delete("/api/estaciones/<ws>/claves")
def accion_revocar(ws):
    if ws.upper() == "TODAS":
        return jsonify({"error": "Las claves se revocan de una estacion concreta"}), 400
    return ordenar("revocar", ws)

# ------------------------------------------------------- ENDPOINTS DE WM_W

@app.put("/api/clima/<ws>")
def actualizar_clima(ws):
    """WM_W nos cuenta el clima de una estación (cada 4 s).
    Cuerpo: {"ciudad", "temperatura", "descripcion", "llueve", "alerta", "error"}"""
    ws = ws.upper()
    datos = request.get_json(silent=True)
    if not isinstance(datos, dict) or "ciudad" not in datos or "alerta" not in datos:
        return jsonify({"error": "Formato: {ciudad, temperatura, descripcion, llueve, alerta, error}"}), 400

    anterior = bd.cargar_clima_ws(ws)
    alerta_antes = anterior["alerta"] if anterior else False
    error_antes = anterior["error"] if anterior else None
    alerta = bool(datos["alerta"])
    error = datos.get("error")
    aviso = None

    # 1. ¿Empieza o se cancela una alerta? -> avisamos a Central por Kafka
    if alerta != alerta_antes:
        tipo = "ALERTA" if alerta else "CANCELADA"
        mensaje = {"tipo": tipo, "ws": ws, "ciudad": datos["ciudad"],
                   "temperatura": datos.get("temperatura"), "llueve": bool(datos.get("llueve")), "ip": request.remote_addr}
        if publicar_clima(mensaje):
            texto = (f"Alerta de clima en {ws} ({datos['ciudad']})" if alerta
                     else f"Alerta de clima cancelada en {ws} ({datos['ciudad']})")
            log(f"[CLIMA] {texto}")
            bd.guardar_mensaje("WM_W", texto)
        else:
            # Kafka no está: guardamos el clima pero dejamos la alerta como estaba,
            # así en el siguiente PUT (4 s) se vuelve a intentar avisar a Central
            alerta = alerta_antes
            aviso = "Kafka no disponible: la alerta se avisará a Central en cuanto vuelva"

    # 2. ¿WM_W no puede acceder al clima? -> se apunta para el Front y Central
    if error and error != error_antes:
        bd.guardar_mensaje("WM_W", f"{ws}: {error}")
        publicar_clima({"tipo": "ERROR", "ws": ws, "ciudad": datos["ciudad"], "error": error, "ip": request.remote_addr})
    elif not error and error_antes:
        bd.guardar_mensaje("WM_W", f"{ws}: clima disponible de nuevo")

    bd.guardar_clima(ws, datos["ciudad"], datos.get("temperatura"), datos.get("descripcion"),
                     alerta, error)
    respuesta = {"ok": True, "ws": ws, "alerta": alerta}
    if aviso:
        respuesta["aviso"] = aviso
        return jsonify(respuesta), 503
    return jsonify(respuesta)


@app.delete("/api/clima/<ws>")
def borrar_clima(ws):
    """Borra el clima de una estación. Si estaba en alerta, se cancela en Central."""
    ws = ws.upper()
    anterior = bd.cargar_clima_ws(ws)
    if anterior is None:
        return jsonify({"error": f"No hay datos de clima de {ws}"}), 404
    if anterior["alerta"] and not publicar_clima({"tipo": "CANCELADA", "ws": ws,
                                                  "ciudad": anterior["ciudad"]}):
        return jsonify({"error": "Kafka no disponible: no se puede cancelar la alerta"}), 503
    bd.borrar_clima(ws)
    bd.guardar_mensaje("API_Central", f"Clima de {ws} borrado")
    log(f"[CLIMA] Clima de {ws} borrado")
    return jsonify({"ok": True, "ws": ws})


# ------------------------------------------------------------------ MAIN

if __name__ == "__main__":
    bd.crear_tablas()       # por si la API arranca antes que Central
    ADMIN_KEY = cargar_admin_key()
    log(f"[API_Central] Clave de administrador para los botones del Front: {ADMIN_KEY}")
    log(f"[API_Central] Escuchando en el puerto {PUERTO} (BD: {bd.RUTA_BD}, Kafka: {BROKER})")
    # threaded=True: cada petición en su hilo, así varios navegadores a la vez no se bloquean
    app.run(host="0.0.0.0", port=PUERTO, threaded=True)
