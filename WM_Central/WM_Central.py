"""
WM_Central - Servidor central del sistema de Water Management.

Uso:  python WM_Central.py <puerto> <ip_broker:puerto_broker>
      python WM_Central.py 5050 localhost:9092

SOCKETS (con los monitores). Tramas (campos separados por '#'):
    REGISTRO#<ID_ESTACION>#<UBICACION>    -> el monitor da de alta / conecta su estación
    FUGA#<ID_ESTACION>                    -> el monitor avisa de una avería
    RECUPERADA#<ID_ESTACION>              -> el monitor avisa de que la avería se ha resuelto
    PING#<ID_ESTACION>                    -> latido del monitor cada 5 s
  Respuestas:  STATUS#OK#<mensaje>   o   STATUS#ERROR#<motivo>

KAFKA (con los engines y los FO). Central:
    lee   wm.solicitudes   -> peticiones de riego (de un FO o del menú de una estación)
    lee   wm.telemetria    -> caudal y volumen de cada estación que riega (cada segundo)
    lee   wm.eventos_ws    -> fin de riego / riego rechazado por la estación
    envía wm.ordenes       -> START / DENEGADO a las estaciones
    envía wm.notificaciones-> AUTORIZADO / DENEGADO / PROGRESO / RESUMEN / AVISO a cada FO
    envía wm.estado_red    -> lista de estaciones con su estado (para que los FO la vean)
    lee   wm.clima         -> alertas de clima de WM_W (llegan a través de API_Central)
    lee   wm.comandos      -> órdenes de los botones del Front (llegan a través de API_Central)

RELEASE 2 - CLIMA: si WM_W avisa de helada o lluvia en la ciudad de una estación, Central
la para (Fuera de Servicio). Si estaba regando, el riego termina con normalidad y después
pasa a Fuera de Servicio. Cuando se cancela la alerta, la estación vuelve a estar disponible
(salvo que también esté parada desde el menú de Central).
Además, Central guarda cada segundo el estado de las estaciones y sus mensajes en la BD
para que API_Central se los pueda dar al Front.

RELEASE 2 - SEGURIDAD:
  - El socket con los monitores va cifrado con TLS (certificado autofirmado).
  - Autenticación: REGISTRO#<ID>#<UBICACION>#<TOKEN>. El token lo da WM_Registry; Central
    lo comprueba en la BD (existe, coincide y no ha caducado). Si es correcto, devuelve la
    clave de cifrado simétrico de esa estación: STATUS#OK#<texto>#<clave>.
  - Cada estación tiene SU clave (Fernet/AES). Todos los mensajes de Kafka entre Central y
    las estaciones van cifrados con ella: {"ws": ID, "cifrado": "<texto cifrado>"}.
    Si un mensaje no se puede descifrar -> "Mensajes no comprensibles" (pantalla, Front y
    auditoría). Se recupera solo cuando las claves vuelven a coincidir.
  - Menú: revocar las claves de una estación -> queda fuera de servicio hasta que su
    monitor se vuelve a autenticar desde su menú.
  - Auditoría: cada evento importante se guarda en la tabla "auditoria" con fecha, quién,
    desde qué IP, qué acción y una descripción.

Las estaciones, operarios y riegos terminados se guardan en SQLite (bd.py). Al arrancar,
las estaciones de la base de datos aparecen como DESCONECTADA hasta que su monitor conecta.
"""

import os
import re
import signal
import socket
import ssl
import sys
import threading
import time
import uuid
from datetime import datetime

import bd
import interfaz
import seguridad
from interfaz import NEGRITA
from config import (TOPIC_SOLICITUDES, TOPIC_ORDENES, TOPIC_TELEMETRIA, TOPIC_EVENTOS_WS,
                    TOPIC_NOTIFICACIONES, TOPIC_ESTADO_RED, TOPIC_CLIMA, TOPIC_COMANDOS,
                    DISPONIBLE, REGANDO, FUGA, FUERA_SERVICIO, DESCONECTADA,
                    crear_topics, crear_productor, crear_consumidor, ESPERA)
from protocolo import enviar, recibir, construir_trama, separar_trama

# ---------------------------------------------------------- CONFIGURACIÓN

PORT = int(sys.argv[1]) if len(sys.argv) > 1 else 5050
BROKER = sys.argv[2] if len(sys.argv) > 2 else 'localhost:9092'
SERVER = "0.0.0.0"          # escucha en todas las interfaces de red
ADDR = (SERVER, PORT)
MAX_CONEXIONES = 10

PATRON_ID = re.compile(r'^WS-\d+$')   # ej: WS-04
CADUCIDAD_SOLICITUD = ESPERA    # s: una solicitud más vieja se deniega (el FO y la WS esperan 10 s y
                            # luego dicen "Imposible conectar": no se puede atender después)
TIMEOUT_MONITOR = 15        # s sin recibir nada de un monitor -> DESCONECTADA
REFRESCO_PANEL = 3          # s entre repintados del panel mientras alguna estación riega

# Colores de FONDO para el panel (códigos ANSI). 30 = letra negra, 5 = parpadeo
COLORES = {
    DISPONIBLE: "\033[30;42m",        # fondo verde
    REGANDO: "\033[5;30;42m",         # fondo verde parpadeando
    FUGA: "\033[30;41m",              # fondo rojo
    FUERA_SERVICIO: "\033[30;43m",    # fondo naranja (amarillo en consola)
    DESCONECTADA: "\033[30;47m",      # fondo gris
}
RESET = "\033[0m"

conexiones_activas = 0
CARPETA_DATOS = os.path.dirname(os.path.abspath(bd.RUTA_BD))   # certificado junto a la BD
contexto_tls = None         # contexto TLS del servidor (se crea al arrancar)
claves = {}                 # ID_ESTACION -> clave simétrica (también en la BD, tabla claves)
claves_revocadas = {}       # ID_ESTACION -> (clave vieja, hasta cuándo): solo para DESCIFRAR
                            # lo que la estación mandó justo antes de enterarse (p. ej. el
                            # resumen del riego que se corta). Nunca se usa para enviar.
VIGENCIA_CLAVE_VIEJA = 20   # s
# ID_ESTACION -> {ubicacion, estado, bloqueada, alerta_clima, addr, riego}
#   bloqueada    = parada a mano desde el menú de Central
#   alerta_clima = parada por el clima (helada o lluvia, avisa WM_W)
#   revocada     = sus claves se han revocado desde el menú (espera a que se reautentique)
#   error_cifrado = texto del último error de cifrado con esa estación (o None)
# riego = None, o el riego en curso: {id, fo, duracion, caudal, volumen, segundos}
estaciones = {}
lock = threading.Lock()     # protege el contador y el diccionario de estaciones
productor = None            # productor de Kafka (None mientras no hay conexión con el broker)
estado_kafka = "conectando..."


def log(texto):
    """Muestra el mensaje en la pantalla de Central y lo guarda en la BD para el Front."""
    interfaz.log(texto)
    try:
        bd.guardar_mensaje("WM_Central", texto)
    except Exception:
        pass                    # si la BD falla, el mensaje al menos sale por pantalla


def parada(datos):
    """True si la estación tiene que estar Fuera de Servicio: parada a mano, por el clima
    o porque se le han revocado las claves."""
    return datos["bloqueada"] or datos["alerta_clima"] or datos.get("revocada", False)


def nueva_estacion(ubicacion, bloqueada=False, alerta_clima=False):
    """Datos en memoria de una estación que todavía no se ha conectado."""
    return {"ubicacion": ubicacion, "bloqueada": bloqueada, "alerta_clima": alerta_clima,
            "revocada": False, "error_cifrado": None,
            "estado": DESCONECTADA, "addr": None, "riego": None}


def auditar(quien, ip, accion, descripcion):
    """Registro de auditoría: fecha y hora (la pone la BD), quién, desde dónde (IP),
    qué acción y la descripción del evento."""
    try:
        bd.guardar_auditoria(quien, ip, accion, descripcion)
    except Exception as e:
        interfaz.log(f"[AUDITORIA] No se ha podido guardar el evento ({e})")


def ip_de(id_ws):
    """IP desde la que está conectado el monitor de una estación (o None)."""
    with lock:
        addr = estaciones.get(id_ws, {}).get("addr")
    return addr[0] if addr else None


# ------------------------------------------------------------- KAFKA: ENVIAR

def publicar(topic, clave, mensaje):
    """Envía un mensaje a Kafka y espera a que el broker lo confirme.
    Las órdenes a las estaciones se cifran con la clave de cada una."""
    if topic == TOPIC_ORDENES:
        enviar_orden(mensaje)
        return
    if productor is None:
        log(f"[KAFKA] Sin conexión con el broker: no se puede enviar a {topic}")
        return
    try:
        productor.send(topic, key=clave, value=mensaje)
        productor.flush()
    except Exception as e:
        log(f"[KAFKA] Error enviando a {topic}: {e}")


def enviar_orden(orden):
    """Cifra la orden con la clave de la estación y la envía: {"ws", "cifrado"}.
    Una orden para todas ("*") se envía una vez por estación, cada una con su clave."""
    if productor is None:
        log(f"[KAFKA] Sin conexión con el broker: no se puede enviar la orden {orden['tipo']}")
        return
    with lock:
        destinos = list(estaciones) if orden["ws"] == "*" else [orden["ws"]]
        claves_destino = {ws: claves.get(ws) for ws in destinos}
        conectadas = {ws for ws in destinos
                      if ws in estaciones and estaciones[ws]["estado"] != DESCONECTADA}
    for ws, clave in claves_destino.items():
        if clave is None:
            # Solo se avisa si está conectada (si no, ya recibirá su estado al autenticarse)
            if orden["ws"] != "*" and ws in conectadas:
                log(f"[CIFRADO] {ws} no tiene clave de cifrado: no se le puede enviar {orden['tipo']}")
            continue
        mensaje = dict(orden, ws=ws)
        try:
            productor.send(TOPIC_ORDENES, key=ws,
                           value={"ws": ws, "cifrado": seguridad.cifrar(clave, mensaje)})
            productor.flush()
        except Exception as e:
            log(f"[KAFKA] Error enviando la orden a {ws}: {e}")


def abrir_mensaje(valor):
    """Descifra un mensaje que viene de una estación: {"ws", "cifrado"} -> diccionario.
    Devuelve None si no se puede (y lo apunta como error de cifrado de esa estación)."""
    ws = valor.get("ws")
    with lock:
        clave = claves.get(ws)
        conocida = ws in estaciones
    if not conocida:
        return None
    vieja = claves_revocadas.get(ws)
    if vieja and vieja[1] > time.time():
        try:                                   # lo último que mandó con la clave revocada
            mensaje = seguridad.descifrar(vieja[0], valor["cifrado"])
            if mensaje.get("ws") == ws and mensaje.get("tipo") != "CLAVE_OK":
                return mensaje
        except seguridad.MensajeIlegible:
            pass
    if clave is None:
        error_cifrado(ws, f"Mensaje de {ws} sin clave de cifrado (tiene que autenticarse)")
        return None
    try:
        mensaje = seguridad.descifrar(clave, valor["cifrado"])
    except seguridad.MensajeIlegible:
        error_cifrado(ws, f"Imposible conectar con {ws}. Mensajes no comprensibles")
        return None
    if mensaje.get("ws") != ws:            # el ID de dentro tiene que ser el de fuera
        error_cifrado(ws, f"Mensaje de {ws} con un ID distinto dentro: descartado")
        return None
    cifrado_correcto(ws)
    return mensaje


def error_cifrado(ws, texto):
    """Apunta un error de cifrado (solo avisa la primera vez, no en cada mensaje)."""
    with lock:
        if ws not in estaciones or estaciones[ws]["error_cifrado"] == texto:
            return
        estaciones[ws]["error_cifrado"] = texto
    log(f"[CIFRADO] *** {texto} ***")
    auditar(ws, ip_de(ws), "ERROR_CIFRADO", texto)


def cancelar_riego_no_iniciado(ws):
    """La estación no ha podido leer la orden de riego (clave distinta): si el riego que le
    reservamos todavía no ha empezado, se cancela y se avisa al operario."""
    with lock:
        datos = estaciones.get(ws)
        riego = datos["riego"] if datos else None
        if riego is None or riego.get("segundos", 0) > 0:
            return
        datos["riego"] = None
        if datos["estado"] == REGANDO:
            datos["estado"] = FUERA_SERVICIO if parada(datos) else DISPONIBLE
    log(f"[CIFRADO] El riego de {ws} se cancela: la estación no ha podido leer la orden")
    notificar(riego["fo"], "DENEGADO", ws,
              f"Imposible conectar con {ws}: mensajes no comprensibles. Riego cancelado",
              riego_id=riego["id"])


def cifrado_correcto(ws):
    """Un mensaje de la estación se ha descifrado bien: si había error, se ha recuperado."""
    with lock:
        if ws not in estaciones or estaciones[ws]["error_cifrado"] is None:
            return
        estaciones[ws]["error_cifrado"] = None
    log(f"[CIFRADO] Comunicación cifrada con {ws} restablecida")
    auditar(ws, ip_de(ws), "CIFRADO_RESTABLECIDO", "Las claves vuelven a coincidir")


def notificar(fo, tipo, ws, texto, **extra):
    """Envía una notificación a un operario (FO). extra = datos adicionales (volumen...)."""
    mensaje = {"fo": fo, "tipo": tipo, "ws": ws, "mensaje": texto}
    mensaje.update(extra)
    publicar(TOPIC_NOTIFICACIONES, fo, mensaje)


def publicar_estado_red(copia):
    """Envía a todos los FO la lista de estaciones con su estado."""
    if productor is None:      # todavía sin Kafka: no avisamos, ya se publicará luego
        return
    lista = [{"ws": id_ws, "ubicacion": datos["ubicacion"], "estado": datos["estado"]}
             for id_ws, datos in sorted(copia.items())]
    publicar(TOPIC_ESTADO_RED, "red", {"estaciones": lista})


# ------------------------------------------------------------------ PANEL

LEYENDA = {DISPONIBLE: "Disponible", REGANDO: "Regando", FUGA: "Fuga",
           FUERA_SERVICIO: "Out of Service", DESCONECTADA: "Desconectada"}
ANCHO_BARRA = 10            # caracteres de la barra de progreso del riego


def barra_progreso(segundos, duracion):
    llenos = min(ANCHO_BARRA, int(ANCHO_BARRA * segundos / duracion)) if duracion else 0
    return "█" * llenos + "░" * (ANCHO_BARRA - llenos) + f" {segundos}/{duracion} s"


def construir_panel(copia):
    """Devuelve las líneas del panel de estaciones (con colores)."""
    agua = bd.agua_por_estacion()      # litros ya regados por cada estación (riegos terminados)
    lineas = [NEGRITA + f"  {'ID':<7} {'ESTADO':<16}{'UBICACION':<19}{'AGUA TOTAL':>10}"
              f"{'CAUDAL':>12}{'VOLUMEN':>10}  {'OPERARIO':<8} PROGRESO" + RESET]
    if not copia:
        lineas.append("  (no hay estaciones dadas de alta: usa la opción 6 del menú)")
    for id_ws in sorted(copia):
        datos = copia[id_ws]
        estado = datos["estado"]
        riego = datos["riego"]
        total = agua.get(id_ws, 0.0) + (riego.get("volumen", 0.0) if riego else 0.0)
        linea = (f"  {id_ws:<7}{COLORES.get(estado, '')} {LEYENDA.get(estado, estado):<14} {RESET} "
                 f"{datos['ubicacion'][:18]:<19}{total:8.1f} L")
        if estado == REGANDO and riego is not None:
            linea += (f"{riego.get('caudal', 0.0):6.1f} L/min{riego.get('volumen', 0.0):8.1f} L"
                      f"  {riego['fo']:<8} "
                      f"{barra_progreso(riego.get('segundos', 0), riego['duracion'])}")
        if datos["alerta_clima"]:
            linea += f"   {NEGRITA}ALERTA CLIMA{RESET}"
        if datos.get("revocada"):
            linea += f"   {NEGRITA}CLAVES REVOCADAS{RESET}"
        elif datos.get("error_cifrado"):
            linea += f"   {NEGRITA}MENSAJES NO COMPRENSIBLES{RESET}"
        lineas.append(linea)
    leyenda = "   ".join(f"{COLORES[e]} {LEYENDA[e]} {RESET}" for e in LEYENDA)
    lineas += ["", "  " + leyenda]
    return lineas


def texto_cabecera():
    with lock:
        monitores = sum(1 for d in estaciones.values() if d["estado"] != DESCONECTADA)
    return (f"WM_Central  ·  Puerto {PORT}  ·  Kafka {BROKER} {estado_kafka}  ·  "
            f"{monitores} estaciones conectadas  ·  {datetime.now().strftime('%H:%M:%S')}")


def mostrar_panel(publicar_red=True):
    """Actualiza el panel de la pantalla y (si se pide) publica el estado a los FO.
    Llamar SIN tener el lock."""
    with lock:
        copia = {id_ws: dict(datos) for id_ws, datos in estaciones.items()}
    interfaz.cabecera(texto_cabecera())
    interfaz.panel(construir_panel(copia))
    if publicar_red:
        publicar_estado_red(copia)


estados_anteriores = {}     # para auditar los cambios de estado de cada estación


def guardar_estado_en_bd():
    """Guarda en la BD la foto del estado de todas las estaciones (la lee API_Central)
    y apunta en la auditoría cada cambio de estado."""
    cambios = []
    with lock:
        lista = []
        for id_ws, d in sorted(estaciones.items()):
            riego = d["riego"] or {}
            lista.append({"ws": id_ws, "ubicacion": d["ubicacion"], "estado": d["estado"],
                          "bloqueada": d["bloqueada"], "alerta_clima": d["alerta_clima"],
                          "operario": riego.get("fo"), "caudal": riego.get("caudal"),
                          "volumen": riego.get("volumen"), "segundos": riego.get("segundos"),
                          "duracion": riego.get("duracion"), "revocada": d["revocada"],
                          "error_cifrado": d["error_cifrado"]})
            anterior = estados_anteriores.get(id_ws)
            if anterior is not None and anterior != d["estado"]:
                cambios.append((id_ws, d["addr"][0] if d["addr"] else None, anterior, d["estado"]))
            estados_anteriores[id_ws] = d["estado"]
    for id_ws, ip, antes, ahora in cambios:
        auditar(id_ws, ip, "CAMBIO_ESTADO", f"{antes} -> {ahora}")
    try:
        bd.guardar_estado_actual(lista)
    except Exception as e:
        interfaz.log(f"[BD] No se ha podido guardar el estado para la API ({e})")


def sincronizar_estaciones():
    """Las altas y bajas las hace WM_Registry en la BD: cada 5 s las traemos a memoria.
    Una estación dada de baja se quita del panel cuando ya no está conectada."""
    try:
        en_bd = {id_ws: (ubic, bloq) for id_ws, ubic, bloq in bd.cargar_estaciones()}
    except Exception:
        return
    cambios = []
    with lock:
        for id_ws, (ubicacion, bloqueada) in en_bd.items():
            if id_ws not in estaciones:
                estaciones[id_ws] = nueva_estacion(ubicacion, bloqueada)
                cambios.append(f"{id_ws} dada de alta en WM_Registry")
        for id_ws in list(estaciones):
            if id_ws not in en_bd and estaciones[id_ws]["estado"] == DESCONECTADA:
                del estaciones[id_ws]
                claves.pop(id_ws, None)
                cambios.append(f"{id_ws} dada de baja en WM_Registry")
    for texto in cambios:
        log(f"[REGISTRY] {texto}")


def refrescar_panel():
    """Hilo:
      - cada segundo actualiza la pantalla (caudal, volumen y progreso en tiempo real)
      - cada REFRESCO_PANEL segundos publica el estado de la red para los FO
    En modo simple (sin terminal) solo se imprime el panel si alguna estación riega."""
    vuelta = 0
    while True:
        time.sleep(1)
        vuelta += 1
        guardar_estado_en_bd()
        if vuelta % 5 == 0:
            sincronizar_estaciones()
        if interfaz.PANTALLA:
            mostrar_panel(publicar_red=False)
        if vuelta % REFRESCO_PANEL == 0:
            with lock:
                alguna_regando = any(d["estado"] == REGANDO for d in estaciones.values())
                copia = {id_ws: dict(datos) for id_ws, datos in estaciones.items()}
            if not interfaz.PANTALLA and alguna_regando:
                mostrar_panel()
            else:
                publicar_estado_red(copia)


# ---------------------------------------------------------------- SERVICIOS

def rechazar(id_estacion, addr, motivo):
    """Autenticación fallida: se apunta en pantalla y en la auditoría."""
    log(f"[AUTENTICACION] RECHAZADA {id_estacion or '?'} desde {addr[0]}: {motivo}")
    auditar(id_estacion or "-", addr[0], "AUTENTICACION_FALLIDA", motivo)
    return construir_trama("STATUS", "ERROR", motivo), False


def servicio_registro(id_estacion, ubicacion, token, addr, misma_conexion=False):
    """Autentica la estación con el token que le dio WM_Registry.
    Si es correcto, la marca como conectada y le devuelve su clave de cifrado.
    misma_conexion = True cuando el monitor se vuelve a autenticar desde su menú
    (p. ej. después de que Central le revoque las claves).
    Devuelve (respuesta, autenticada_ok)."""
    if not id_estacion:
        return rechazar(id_estacion, addr, "Falta el ID de la estacion")
    if not PATRON_ID.match(id_estacion):
        return rechazar(id_estacion, addr, "ID no valido. Formato esperado: WS-<numero>")
    if not ubicacion:
        return rechazar(id_estacion, addr, "Falta la ubicacion")

    # 1. ¿El token es el que dio WM_Registry y no ha caducado?
    correcto, motivo = bd.comprobar_token(id_estacion, token)
    if not correcto:
        return rechazar(id_estacion, addr, f"La estacion {id_estacion} {motivo}")

    with lock:
        if id_estacion not in estaciones:       # se ha dado de alta después de arrancar
            estaciones[id_estacion] = nueva_estacion(ubicacion)
        datos = estaciones[id_estacion]
        if not misma_conexion and datos["estado"] != DESCONECTADA:
            ya_conectada = True
        else:
            ya_conectada = False
            revocada_antes = datos["revocada"]
            # 2. La clave de cifrado: la que ya tenía, o una nueva (primera vez o revocada)
            clave = claves.get(id_estacion)
            clave_nueva = clave is None
            if clave_nueva:
                clave = seguridad.nueva_clave()
                claves[id_estacion] = clave
            datos["revocada"] = False
            datos["error_cifrado"] = None
            datos["ubicacion"] = ubicacion
            datos["addr"] = addr
            # Si tenía un riego a medias (p. ej. se cayó solo el monitor), lo conservamos
            if datos["riego"] is not None:
                datos["estado"] = REGANDO
            elif parada(datos):
                datos["estado"] = FUERA_SERVICIO
            else:
                datos["estado"] = DISPONIBLE
            sigue_parada = parada(datos) and datos["riego"] is None
    if ya_conectada:
        return rechazar(id_estacion, addr, f"La estacion {id_estacion} ya esta conectada")

    if clave_nueva:
        bd.guardar_clave(id_estacion, clave)
    bd.guardar_estacion(id_estacion, ubicacion)   # por si el monitor trae otra ubicación
    accion = "REAUTENTICACION" if misma_conexion else "AUTENTICACION_OK"
    log(f"[AUTENTICACION] {id_estacion} ({ubicacion}) autenticada desde {addr[0]}:{addr[1]}"
        f"{' con clave nueva' if clave_nueva else ''}")
    auditar(id_estacion, addr[0], accion,
            f"Ubicacion: {ubicacion}. {'Clave de cifrado nueva' if clave_nueva else 'Mantiene su clave'}")

    if sigue_parada:
        publicar(TOPIC_ORDENES, id_estacion, {"tipo": "BLOQUEAR", "ws": id_estacion})
    elif revocada_antes:
        # Le da tiempo al monitor a pasarle la clave nueva a su engine antes de la orden
        threading.Timer(2, publicar, args=(TOPIC_ORDENES, id_estacion,
                                           {"tipo": "ACTIVAR", "ws": id_estacion})).start()
        log(f"[AUTENTICACION] {id_estacion} tiene claves nuevas: vuelve a estar en servicio")

    return construir_trama("STATUS", "OK", "Estacion autenticada correctamente", clave), True


def cambiar_estado(id_estacion, nuevo_estado):
    """Cambia el estado de una estación que ya existe.
    Si se pide DISPONIBLE pero la estación está parada (a mano o por el clima),
    queda FUERA_SERVICIO."""
    with lock:
        if id_estacion not in estaciones:
            return False
        if nuevo_estado == DISPONIBLE and parada(estaciones[id_estacion]):
            nuevo_estado = FUERA_SERVICIO
        estaciones[id_estacion]["estado"] = nuevo_estado
    return True


def avisar_si_regando(id_estacion, texto):
    """Si la estación tenía un riego en curso, avisa al operario que lo pidió."""
    with lock:
        riego = estaciones[id_estacion]["riego"] if id_estacion in estaciones else None
    if riego is not None:
        notificar(riego["fo"], "AVISO", id_estacion, texto, riego_id=riego["id"])


def procesar(trama, addr, id_conexion):
    """Parsea la trama y decide qué servicio la atiende.
    id_conexion es la estación registrada en esta conexión (o None).
    Devuelve (respuesta, id_conexion actualizado)."""
    campos = separar_trama(trama)
    comando = campos[0].upper()

    if comando == "REGISTRO":
        if len(campos) != 4:
            rechazar(campos[1] if len(campos) > 1 else None, addr, "Autenticacion sin token")
            return construir_trama("STATUS", "ERROR",
                                   "Formato incorrecto. Usa REGISTRO#<ID>#<UBICACION>#<TOKEN>"), id_conexion
        if id_conexion is not None and id_conexion != campos[1]:
            return construir_trama("STATUS", "ERROR",
                                   f"Esta conexion ya es la estacion {id_conexion}"), id_conexion
        respuesta, ok = servicio_registro(campos[1], campos[2], campos[3], addr,
                                          misma_conexion=id_conexion is not None)
        if ok:
            return respuesta, campos[1]
        return respuesta, id_conexion

    # El resto de comandos solo se aceptan después de registrarse
    if id_conexion is None:
        return construir_trama("STATUS", "ERROR", "Primero hay que registrarse"), id_conexion

    if comando == "PING":
        with lock:
            revocada = estaciones.get(id_conexion, {}).get("revocada", False)
        if revocada:
            return construir_trama("STATUS", "REVOCADA",
                                   "WM_Central ha revocado las claves de la estacion. "
                                   "Hay que volver a autenticarse"), id_conexion
        return construir_trama("STATUS", "OK", "PONG"), id_conexion

    if comando in ("FUGA", "RECUPERADA"):
        if len(campos) != 2 or campos[1] != id_conexion:
            return construir_trama("STATUS", "ERROR",
                                   f"Formato incorrecto. Usa {comando}#{id_conexion}"), id_conexion
        if comando == "FUGA":
            cambiar_estado(id_conexion, FUGA)
            log(f"[AVERIA] {id_conexion}: FUGA detectada por el monitor")
            auditar(id_conexion, addr[0], "FUGA", "Averia detectada por el monitor")
            avisar_si_regando(id_conexion, f"FUGA detectada en {id_conexion}: el riego se corta")
        else:
            cambiar_estado(id_conexion, DISPONIBLE)
            log(f"[AVERIA] {id_conexion}: averia resuelta, vuelve a estar disponible")
            auditar(id_conexion, addr[0], "AVERIA_RESUELTA", "El engine vuelve a responder OK")
        return construir_trama("STATUS", "OK", f"{comando} recibido"), id_conexion

    return construir_trama("STATUS", "ERROR", f"Comando desconocido: {comando}"), id_conexion


# ------------------------------------------------------- HILO POR CLIENTE

def atender_cliente(conn, addr):
    global conexiones_activas
    log(f"[NUEVA CONEXIÓN] {addr[0]}:{addr[1]} conectado.")
    id_conexion = None      # qué estación es este monitor (se sabe al registrarse)
    conn.settimeout(TIMEOUT_MONITOR)
    try:
        # Canal cifrado con TLS: si el cliente no habla TLS, se rechaza
        conn = contexto_tls.wrap_socket(conn, server_side=True)
    except (ssl.SSLError, OSError) as e:
        log(f"[TLS] {addr[0]}: conexion rechazada, no usa un canal cifrado ({e})")
        auditar("-", addr[0], "CONEXION_RECHAZADA", f"Sin TLS: {e}")
        conn.close()
        with lock:
            conexiones_activas -= 1
        return
    try:
        while True:
            trama = recibir(conn)
            if trama is None:          # el monitor ha cerrado o se ha caído
                break

            es_ping = trama.upper().startswith("PING")
            if not es_ping:                    # el latido no se muestra, sería cada 5 s
                # El token no se muestra en pantalla (es una credencial)
                visible = re.sub(r'^(REGISTRO#[^#]*#[^#]*#).*$', r'\1<token>', trama)
                log(f"[{addr[0]}] Trama recibida: {visible}")
            respuesta, id_conexion = procesar(trama, addr, id_conexion)
            if not es_ping:
                visible = re.sub(r'^(STATUS#OK#[^#]*#).*$', r'\1<clave>', respuesta)
                log(f"[{addr[0]}] Respuesta: {visible}")
            enviar(conn, respuesta)

            if respuesta.startswith("STATUS#OK") and not es_ping:   # algo ha cambiado
                mostrar_panel()
    except socket.timeout:
        log(f"[TIMEOUT] {addr[0]}: {TIMEOUT_MONITOR} s sin recibir nada del monitor")
    except (ConnectionResetError, BrokenPipeError, OSError):
        pass
    finally:
        conn.close()
        log(f"[DESCONEXIÓN] {addr[0]} ({id_conexion or 'sin registrar'})")
        if id_conexion is not None:
            auditar(id_conexion, addr[0], "DESCONEXION", "Se ha perdido la conexion con el monitor")
            cambiar_estado(id_conexion, DESCONECTADA)
            avisar_si_regando(id_conexion, f"Se ha perdido la conexión con {id_conexion}")
            mostrar_panel()
        with lock:
            conexiones_activas -= 1


# ---------------------------------------------------- KAFKA: SOLICITUDES

def denegar(solicitud, motivo):
    """Avisa al operario (y a la estación, si la petición vino de su menú) de que no se riega."""
    log(f"[SOLICITUD] DENEGADA: {motivo}")
    auditar(solicitud["fo"], solicitud.get("ip"), "RIEGO_DENEGADO",
            f"{solicitud['ws']}: {motivo}")
    notificar(solicitud["fo"], "DENEGADO", solicitud["ws"], motivo, riego_id=solicitud["id"])
    if solicitud.get("origen") == "WS":
        publicar(TOPIC_ORDENES, solicitud["ws"],
                 {"tipo": "DENEGADO", "ws": solicitud["ws"],
                  "riego_id": solicitud["id"], "motivo": motivo})


def procesar_solicitud(solicitud):
    """Un operario pide regar. Se comprueba todo y se autoriza o se deniega.
    solicitud = {id, fo, ws, duracion, origen ('FO' o 'WS'), hora}"""
    ws = solicitud["ws"]
    fo = solicitud["fo"]
    duracion = int(solicitud["duracion"])
    log(f"[SOLICITUD] {fo} pide regar en {ws} durante {duracion} s "
          f"(desde {'la app FO' if solicitud.get('origen') == 'FO' else 'el menú de la estación'})")
    auditar(fo, solicitud.get("ip"), "SOLICITUD_RIEGO",
            f"{ws} durante {duracion} s (origen {solicitud.get('origen', 'FO')})")

    # 1. ¿Es demasiado vieja? (p. ej. se pidió mientras Central estaba caída)
    if time.time() - solicitud.get("hora", time.time()) > CADUCIDAD_SOLICITUD:
        denegar(solicitud, "Solicitud caducada (WM_Central no estaba disponible)")
        return

    # 2. ¿Existe el operario?
    if not bd.existe_operario(fo):
        denegar(solicitud, f"El operario {fo} no esta dado de alta")
        return

    if duracion <= 0:
        denegar(solicitud, "La duracion tiene que ser mayor que 0")
        return

    # 3. ¿La estación existe y está disponible? Si lo está, la reservamos (REGANDO)
    with lock:
        if ws not in estaciones:
            motivo = f"La estacion {ws} no existe"
        elif estaciones[ws]["error_cifrado"]:
            motivo = f"Imposible conectar con {ws}: mensajes no comprensibles (clave de cifrado)"
        elif estaciones[ws]["estado"] != DISPONIBLE:
            motivo = f"La estacion {ws} no esta disponible ({estaciones[ws]['estado']})"
        else:
            motivo = None
            estaciones[ws]["estado"] = REGANDO
            estaciones[ws]["riego"] = {"id": solicitud["id"], "fo": fo, "duracion": duracion,
                                       "caudal": 0.0, "volumen": 0.0, "segundos": 0}
    if motivo is not None:
        denegar(solicitud, motivo)
        return

    # 4. Todo correcto: avisamos al operario y damos la orden a la estación
    log(f"[SOLICITUD] AUTORIZADA: {ws} empieza a regar para {fo}")
    auditar(fo, solicitud.get("ip"), "RIEGO_AUTORIZADO", f"{ws} durante {duracion} s")
    notificar(fo, "AUTORIZADO", ws, f"Riego autorizado en {ws} durante {duracion} s",
              riego_id=solicitud["id"])
    publicar(TOPIC_ORDENES, ws, {"tipo": "START", "ws": ws, "riego_id": solicitud["id"],
                                 "fo": fo, "duracion": duracion})
    mostrar_panel()


# ----------------------------------------------- KAFKA: TELEMETRÍA Y EVENTOS

def procesar_telemetria(dato):
    """La estación nos manda cada segundo cómo va el riego.
    dato = {ws, riego_id, fo, caudal, volumen, segundos, duracion, hora}"""
    ws = dato["ws"]
    with lock:
        if ws not in estaciones:
            return
        riego = estaciones[ws]["riego"]
        if riego is None:
            # Central se ha reiniciado en mitad de un riego: lo recuperamos con estos datos
            # (solo si el dato es reciente y la estación está conectada y sin avería)
            reciente = time.time() - dato.get("hora", 0) < 10
            if not reciente or estaciones[ws]["estado"] not in (DISPONIBLE, REGANDO):
                return
            riego = {"id": dato["riego_id"], "fo": dato["fo"], "duracion": dato["duracion"]}
            estaciones[ws]["riego"] = riego
            estaciones[ws]["estado"] = REGANDO
            log(f"[RIEGO] Recuperado el riego en curso de {ws} (operario {dato['fo']})")
        elif riego["id"] != dato["riego_id"]:
            return                     # dato de un riego antiguo: no nos interesa
        riego["caudal"] = dato["caudal"]
        riego["volumen"] = dato["volumen"]
        riego["segundos"] = dato["segundos"]

    # Al operario le reenviamos el progreso de SU riego
    notificar(dato["fo"], "PROGRESO", ws,
              f"{dato['caudal']:.1f} L/min | {dato['volumen']:.1f} L | "
              f"{dato['segundos']}/{dato['duracion']} s",
              riego_id=dato["riego_id"], caudal=dato["caudal"], volumen=dato["volumen"],
              segundos=dato["segundos"])


def terminar_riego(ws, riego_id):
    """Quita el riego de la estación y, si seguía REGANDO, la deja libre otra vez."""
    with lock:
        if ws not in estaciones:
            return
        riego = estaciones[ws]["riego"]
        if riego is not None and riego["id"] != riego_id:
            return                     # es de otro riego: no tocamos el actual
        estaciones[ws]["riego"] = None
        if estaciones[ws]["estado"] == REGANDO:
            estaciones[ws]["estado"] = (FUERA_SERVICIO if parada(estaciones[ws])
                                        else DISPONIBLE)


def procesar_evento(evento):
    """La estación avisa de que un riego ha terminado o de que no ha podido empezar.
    FIN_RIEGO = {tipo, ws, riego_id, fo, inicio, volumen, duracion, motivo}
    RECHAZADO = {tipo, ws, riego_id, fo, motivo}
    CLAVE_OK  = {tipo, ws}  el engine estrena clave: si se ha podido descifrar, coinciden"""
    ws = evento["ws"]
    if evento["tipo"] == "CLAVE_OK":
        return                 # descifrarlo ya ha marcado el cifrado como correcto
    fo = evento["fo"]

    if evento["tipo"] == "FIN_RIEGO":
        log(f"[RIEGO] {ws} ha terminado ({evento['motivo']}): "
              f"{evento['volumen']:.1f} L en {evento['duracion']} s")
        auditar(ws, ip_de(ws), "FIN_RIEGO",
                f"Operario {fo}: {evento['volumen']:.1f} L en {evento['duracion']} s ({evento['motivo']})")
        terminar_riego(ws, evento["riego_id"])
        bd.guardar_riego(ws, fo, evento["inicio"], evento["duracion"],
                         evento["volumen"], evento["motivo"])
        parar_si_alerta_clima(ws)
        notificar(fo, "RESUMEN", ws,
                  f"Riego terminado ({evento['motivo']}): {evento['volumen']:.1f} L "
                  f"en {evento['duracion']} s",
                  riego_id=evento["riego_id"], volumen=evento["volumen"],
                  duracion=evento["duracion"], motivo=evento["motivo"])
        mostrar_panel()

    elif evento["tipo"] == "RECHAZADO":
        log(f"[RIEGO] {ws} ha rechazado el riego: {evento['motivo']}")
        terminar_riego(ws, evento["riego_id"])
        notificar(fo, "DENEGADO", ws, f"La estacion ha rechazado el riego: {evento['motivo']}",
                  riego_id=evento["riego_id"])
        mostrar_panel()

# ------------------------------------------------------ KAFKA: CLIMA (WM_W)

def parar_si_alerta_clima(ws):
    """Después de un riego: si la estación tiene alerta de clima, se le manda parar."""
    with lock:
        alerta = ws in estaciones and estaciones[ws]["alerta_clima"]
    if alerta:
        publicar(TOPIC_ORDENES, ws, {"tipo": "BLOQUEAR", "ws": ws})
        log(f"[CLIMA] {ws} ha terminado su riego: queda fuera de servicio por la alerta de clima")


def procesar_clima(aviso):
    """WM_W (a través de API_Central) avisa de una alerta de clima, de su cancelación
    o de que no puede acceder al clima.
    aviso = {tipo: ALERTA | CANCELADA | ERROR, ws, ciudad, temperatura, llueve, error}"""
    ws = aviso["ws"]
    tipo = aviso["tipo"]

    if tipo == "ERROR":
        texto = aviso.get('error', 'Imposible acceder al clima')
        log(f"[CLIMA] {ws}: {texto}")
        auditar("WM_W", aviso.get("ip"), "ERROR_CLIMA", f"{ws}: {texto}")
        return

    with lock:
        if ws not in estaciones:
            return                              # estación no dada de alta: no hacemos nada
        datos = estaciones[ws]
        nueva = tipo == "ALERTA"
        if datos["alerta_clima"] == nueva:
            return                              # ya lo sabíamos (aviso repetido)
        datos["alerta_clima"] = nueva
        regando = datos["riego"] is not None
        if nueva and datos["estado"] == DISPONIBLE:
            datos["estado"] = FUERA_SERVICIO
        elif not nueva and datos["estado"] == FUERA_SERVICIO and not datos["bloqueada"]:
            datos["estado"] = DISPONIBLE
        bloqueada_a_mano = datos["bloqueada"]

    if tipo == "ALERTA":
        motivo = "lluvia" if aviso.get("llueve") else f"{aviso.get('temperatura')} ºC"
        if regando:
            # El riego en curso termina con normalidad; al llegar su FIN_RIEGO se para
            log(f"[CLIMA] Alerta en {ws} ({aviso.get('ciudad')}: {motivo}). "
                f"Terminará su riego y quedará fuera de servicio")
        else:
            publicar(TOPIC_ORDENES, ws, {"tipo": "BLOQUEAR", "ws": ws})
            log(f"[CLIMA] Alerta en {ws} ({aviso.get('ciudad')}: {motivo}). Fuera de servicio")
        auditar("WM_W", aviso.get("ip"), "ALERTA_CLIMA", f"{ws} ({aviso.get('ciudad')}): {motivo}")
    else:
        auditar("WM_W", aviso.get("ip"), "ALERTA_CLIMA_CANCELADA", f"{ws} ({aviso.get('ciudad')})")
        if bloqueada_a_mano:
            log(f"[CLIMA] Alerta cancelada en {ws}, pero sigue parada desde el menú de Central")
        else:
            publicar(TOPIC_ORDENES, ws, {"tipo": "ACTIVAR", "ws": ws})
            log(f"[CLIMA] Alerta cancelada en {ws} ({aviso.get('ciudad')}). Vuelve a estar disponible")
    mostrar_panel()


# --------------------------------------------- MENÚ: PARAR / REANUDAR ESTACIONES

def elegir_estaciones(texto):
    """Convierte lo que escribe el usuario en (lista de IDs, destino de la orden).
    'todas' o '*' -> todas las estaciones conocidas, y la orden va a '*'.
    Devuelve (None, None) si la estación no existe."""
    texto = texto.strip().upper()
    with lock:
        if texto in ("*", "TODAS"):
            return sorted(estaciones), "*"
        if texto in estaciones:
            return [texto], texto
    return None, None


def bloquear_estaciones(texto):
    """Parar: la estación (o todas) pasa a Fuera de Servicio y no acepta riegos.
    Si estaba regando, el engine corta el riego y nos manda el FIN_RIEGO."""
    ids, destino = elegir_estaciones(texto)
    if ids is None:
        log(f"[MENU] La estacion {texto.strip().upper()} no existe")
        return
    regando = []
    with lock:
        for id_ws in ids:
            datos = estaciones[id_ws]
            datos["bloqueada"] = True
            if datos["estado"] in (DISPONIBLE, REGANDO):
                datos["estado"] = FUERA_SERVICIO
            # (si está en FUGA o DESCONECTADA se queda así; al volver pasará a Fuera de Servicio)
            if datos["riego"] is not None:
                regando.append((id_ws, datos["riego"]))
    for id_ws in ids:
        bd.guardar_bloqueo(id_ws, True)
    for id_ws, riego in regando:
        notificar(riego["fo"], "AVISO", id_ws,
                  f"{id_ws} ha sido puesta fuera de servicio por Central: el riego se corta",
                  riego_id=riego["id"])
    publicar(TOPIC_ORDENES, destino, {"tipo": "BLOQUEAR", "ws": destino})
    log(f"[MENU] Fuera de servicio: {', '.join(ids) if ids else '(ninguna)'}")
    for id_ws in ids:
        auditar("WM_Central", None, "BLOQUEO", f"{id_ws} parada desde el menu de Central")
    mostrar_panel()


def activar_estaciones(texto):
    """Reanudar: la estación (o todas) vuelve a estar disponible."""
    ids, destino = elegir_estaciones(texto)
    if ids is None:
        log(f"[MENU] La estacion {texto.strip().upper()} no existe")
        return
    activadas, con_alerta = [], []
    with lock:
        for id_ws in ids:
            datos = estaciones[id_ws]
            datos["bloqueada"] = False
            if datos["alerta_clima"] or datos["revocada"]:
                con_alerta.append(id_ws)       # el clima o las claves mandan: sigue parada
                continue
            activadas.append(id_ws)
            if datos["estado"] == FUERA_SERVICIO:
                datos["estado"] = DISPONIBLE
    for id_ws in ids:
        bd.guardar_bloqueo(id_ws, False)
    for id_ws in activadas:
        publicar(TOPIC_ORDENES, id_ws, {"tipo": "ACTIVAR", "ws": id_ws})
    log(f"[MENU] Reactivadas: {', '.join(activadas) if activadas else '(ninguna)'}")
    for id_ws in activadas:
        auditar("WM_Central", None, "DESBLOQUEO", f"{id_ws} reanudada desde el menu de Central")
    if con_alerta:
        log(f"[MENU] Siguen fuera de servicio (alerta de clima o claves revocadas): "
            f"{', '.join(con_alerta)}")
    mostrar_panel()


def cortar_riego(texto):
    """Corta el riego en curso de una estación, que queda disponible para otro riego."""
    id_ws = texto.strip().upper()
    with lock:
        riego = estaciones[id_ws]["riego"] if id_ws in estaciones else None
    if riego is None:
        log(f"[MENU] {id_ws} no esta regando")
        return
    notificar(riego["fo"], "AVISO", id_ws, f"Central ha cortado el riego en {id_ws}",
              riego_id=riego["id"])
    publicar(TOPIC_ORDENES, id_ws, {"tipo": "STOP", "ws": id_ws, "riego_id": riego["id"]})
    log(f"[MENU] Orden STOP enviada a {id_ws} (el resumen llegará al terminar)")


def iniciar_riego_central(texto, texto_duracion):
    """Central ordena un riego en una estación (o en todas las que estén disponibles).
    El operario que aparece es CENTRAL."""
    try:
        duracion = int(texto_duracion)
    except ValueError:
        log("[MENU] La duracion tiene que ser un numero")
        return
    if duracion <= 0:
        log("[MENU] La duracion tiene que ser mayor que 0")
        return
    ids, destino = elegir_estaciones(texto)
    if ids is None:
        log(f"[MENU] La estacion {texto.strip().upper()} no existe")
        return

    ordenes = []
    with lock:
        for id_ws in ids:
            if estaciones[id_ws]["estado"] != DISPONIBLE or estaciones[id_ws]["error_cifrado"]:
                log(f"[MENU] {id_ws} no esta disponible ({estaciones[id_ws]['estado']}"
                    f"{', error de cifrado' if estaciones[id_ws]['error_cifrado'] else ''})")
                continue
            riego_id = str(uuid.uuid4())[:8]
            estaciones[id_ws]["estado"] = REGANDO
            estaciones[id_ws]["riego"] = {"id": riego_id, "fo": "CENTRAL", "duracion": duracion,
                                          "caudal": 0.0, "volumen": 0.0, "segundos": 0}
            ordenes.append((id_ws, riego_id))
    for id_ws, riego_id in ordenes:
        publicar(TOPIC_ORDENES, id_ws, {"tipo": "START", "ws": id_ws, "riego_id": riego_id,
                                        "fo": "CENTRAL", "duracion": duracion})
        log(f"[MENU] Riego iniciado en {id_ws} durante {duracion} s")
    if ordenes:
        mostrar_panel()


def revocar_claves(texto):
    """Revoca (borra) la clave de cifrado de una estación ante una posible vulnerabilidad.
    La estación queda fuera de servicio hasta que su monitor se vuelva a autenticar desde
    su menú: entonces Central le da una clave nueva."""
    id_ws = texto.strip().upper()
    with lock:
        if id_ws not in estaciones:
            datos = None
        else:
            datos = estaciones[id_ws]
            clave_vieja = claves.pop(id_ws, None)
            if clave_vieja:
                claves_revocadas[id_ws] = (clave_vieja, time.time() + VIGENCIA_CLAVE_VIEJA)
            datos["revocada"] = True
            if datos["estado"] in (DISPONIBLE, REGANDO):
                datos["estado"] = FUERA_SERVICIO
            riego = datos["riego"]
    if datos is None:
        log(f"[MENU] La estacion {id_ws} no existe")
        return
    # Última orden con la clave vieja: que pare (si regaba, el riego se corta)
    if clave_vieja and productor is not None:
        try:
            productor.send(TOPIC_ORDENES, key=id_ws, value={
                "ws": id_ws, "cifrado": seguridad.cifrar(clave_vieja, {"tipo": "BLOQUEAR", "ws": id_ws})})
            productor.flush()
        except Exception as e:
            log(f"[KAFKA] No se ha podido avisar a {id_ws} ({e})")
    if riego is not None:
        notificar(riego["fo"], "AVISO", id_ws,
                  f"Central ha revocado las claves de {id_ws}: el riego se corta",
                  riego_id=riego["id"])
    bd.borrar_clave(id_ws)
    log(f"[SEGURIDAD] Claves de {id_ws} revocadas: queda fuera de servicio hasta que "
        f"su monitor se vuelva a autenticar")
    auditar("WM_Central", None, "REVOCACION_CLAVES", f"Claves de {id_ws} revocadas desde el menu")
    mostrar_panel()


OPCIONES_MENU = [("1", "Iniciar riego"), ("2", "Parar"), ("3", "Reanudar"), ("4", "Cortar riego"),
                 ("5", "Redibujar"), ("6", "Revocar claves")]
LINEAS_MENU = ["  " + "  ".join(f"{NEGRITA}[{n}]{RESET} {texto}" for n, texto in OPCIONES_MENU)]

def menu_central():
    """Hilo con el menú de Central. Si no hay teclado (p. ej. en Docker sin -it), se cierra."""
    time.sleep(1)       # que salgan antes los mensajes de arranque
    interfaz.menu(LINEAS_MENU)
    while True:
        if not interfaz.PANTALLA:
            print("\n".join(LINEAS_MENU) + RESET)
        try:
            opcion = interfaz.pedir("> ").strip()
            if opcion == "1":
                estacion = interfaz.pedir("Estación (ej: WS-01, o 'todas'): ")
                iniciar_riego_central(estacion, interfaz.pedir("Duración en segundos: "))
            elif opcion == "2":
                bloquear_estaciones(interfaz.pedir("Estación a parar (ej: WS-01, o 'todas'): "))
            elif opcion == "3":
                activar_estaciones(interfaz.pedir("Estación a reanudar (ej: WS-01, o 'todas'): "))
            elif opcion == "4":
                cortar_riego(interfaz.pedir("Estación (ej: WS-01): "))
            elif opcion == "5":
                interfaz.redibujar_todo()
                mostrar_panel(publicar_red=False)
            elif opcion == "6":
                revocar_claves(interfaz.pedir("Estación a la que revocar las claves (ej: WS-01): "))
            elif opcion:
                log(f"[MENU] Opción no válida: {opcion}")
        except EOFError:
            log("[MENU] Sin entrada por teclado: el menú de Central queda desactivado")
            return

# ------------------------------------------------- ÓRDENES DESDE EL FRONT

def procesar_comando(comando):
    """Un botón del Front (a través de API_Central): se hace lo mismo que con el menú.
    comando = {accion: riego | parar | reanudar | cortar | revocar, ws, duracion?, ip, hora}
    Una orden vieja (p. ej. enviada justo antes de que Central se cayera) no se ejecuta."""
    accion, ws, ip = comando["accion"], comando["ws"], comando.get("ip")
    if time.time() - comando.get("hora", 0) > ESPERA:
        log(f"[FRONT] Orden caducada, no se ejecuta: {accion} {ws}")
        return
    log(f"[FRONT] Orden desde el Front ({ip}): {accion} {ws}")
    auditar("Front", ip, "ORDEN_FRONT",
            f"{accion} {ws}" + (f" durante {comando['duracion']} s" if accion == "riego" else ""))
    if accion == "riego":
        iniciar_riego_central(ws, str(comando["duracion"]))
    elif accion == "parar":
        bloquear_estaciones(ws)
    elif accion == "reanudar":
        activar_estaciones(ws)
    elif accion == "cortar":
        cortar_riego(ws)
    elif accion == "revocar":
        revocar_claves(ws)
    else:
        log(f"[FRONT] Accion desconocida: {accion}")


# ------------------------------------------------------ KAFKA: HILO LECTOR

def conectar_kafka():
    """Se conecta al broker. Si no está, reintenta cada 5 s (los sockets siguen funcionando)."""
    global productor, estado_kafka
    while True:
        try:
            crear_topics(BROKER)
            productor = crear_productor(BROKER)
            # Grupo "central" y 'earliest': si Central se cae, al volver lee lo que se perdió
            consumidor = crear_consumidor(BROKER, [TOPIC_SOLICITUDES, TOPIC_TELEMETRIA, TOPIC_EVENTOS_WS, TOPIC_CLIMA, TOPIC_COMANDOS], "central", "earliest")
            estado_kafka = "conectado"
            log(f"[KAFKA] Conectado al broker {BROKER}")
            return consumidor
        except Exception as e:
            estado_kafka = "NO DISPONIBLE"
            log(f"[KAFKA] Broker {BROKER} no disponible ({e}). Reintento en 5 s")
            time.sleep(5)


def escuchar_kafka():
    """Hilo que lee los mensajes de Kafka y llama a la función que toca según el topic."""
    global estado_kafka
    consumidor = conectar_kafka()
    mostrar_panel()
    while True:
        # max_records=1: procesamos de uno en uno y confirmamos (commit) cada uno
        try:
            lotes = consumidor.poll(timeout_ms=1000, max_records=1)
        except Exception as e:
            estado_kafka = "SIN CONEXIÓN"
            log(f"[KAFKA] Sin conexión con el broker ({e}). Reintentando en 5 s")
            time.sleep(5)
            continue
        if estado_kafka != "conectado":
            estado_kafka = "conectado"
            log("[KAFKA] Conexión con el broker recuperada")
        for mensajes in lotes.values():
            for msg in mensajes:
                try:
                    if msg.topic == TOPIC_CLIMA:
                        procesar_clima(msg.value)
                        continue
                    if msg.topic == TOPIC_COMANDOS:
                        procesar_comando(msg.value)
                        continue
                    valor = msg.value
                    if "cifrado" in valor:                  # viene de una estación
                        valor = abrir_mensaje(valor)
                        if valor is None:
                            continue
                    elif msg.topic != TOPIC_SOLICITUDES or valor.get("origen") == "WS":
                        # Sin cifrar solo pueden llegar las solicitudes de los FO y el aviso
                        # del engine de que no entiende a Central (no lleva nada secreto)
                        if valor.get("tipo") == "ERROR_CLAVE":
                            error_cifrado(valor["ws"], f"{valor['ws']} no entiende los mensajes "
                                                       f"de WM_Central (clave distinta)")
                            cancelar_riego_no_iniciado(valor["ws"])
                        else:
                            error_cifrado(valor.get("ws"), f"Mensaje sin cifrar de "
                                                           f"{valor.get('ws')}: descartado")
                        continue
                    if msg.topic == TOPIC_SOLICITUDES:
                        procesar_solicitud(valor)
                    elif msg.topic == TOPIC_TELEMETRIA:
                        procesar_telemetria(valor)
                    elif msg.topic == TOPIC_EVENTOS_WS:
                        procesar_evento(valor)
                except (KeyError, ValueError, TypeError, AttributeError) as e:
                    log(f"[KAFKA] Mensaje mal formado en {msg.topic} ({e})")
        if lotes:
            try:
                consumidor.commit()
            except Exception as e:
                log(f"[KAFKA] No se ha podido confirmar el mensaje ({e})")     


# ------------------------------------------------------------------ MAIN

def start():
    global conexiones_activas, contexto_tls
    # Si se cierra la terminal (o la pestaña de AWS) con "docker attach" abierto, llega la
    # señal SIGHUP: la ignoramos para que Central siga funcionando
    if hasattr(signal, "SIGHUP"):            # en Windows no existe
        signal.signal(signal.SIGHUP, signal.SIG_IGN)
    interfaz.iniciar()

    # Base de datos: crear tablas si hace falta y cargar las estaciones conocidas
    bd.crear_tablas()
    alertas = bd.cargar_alertas_clima()      # alertas de clima que seguían activas
    for id_ws, ubicacion, bloqueada in bd.cargar_estaciones():
        estaciones[id_ws] = nueva_estacion(ubicacion, bloqueada, id_ws in alertas)
    # Las claves se guardan en la BD: si Central se reinicia, los mensajes que se quedaron
    # en Kafka se pueden seguir descifrando
    claves.update(bd.cargar_claves())
    # Certificado TLS para el canal con los monitores (se crea la primera vez)
    contexto_tls = seguridad.contexto_servidor(CARPETA_DATOS, "central")

    server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    server.bind(ADDR)
    server.listen()

    log("[STARTING] WM_Central inicializándose...")
    log(f"[LISTENING] Escuchando en el puerto {PORT} (canal cifrado con TLS)")
    log(f"[BD] {bd.RUTA_BD}: {len(estaciones)} estaciones, "f"operarios: {', '.join(bd.cargar_operarios())}")

    mostrar_panel(publicar_red=False)

    threading.Thread(target=escuchar_kafka, daemon=True).start()
    threading.Thread(target=refrescar_panel, daemon=True).start()
    threading.Thread(target=menu_central, daemon=True).start()

    try:
        while True:
            conn, addr = server.accept()
            with lock:
                hay_sitio = conexiones_activas < MAX_CONEXIONES
                if hay_sitio:
                    conexiones_activas += 1

            if hay_sitio:
                hilo = threading.Thread(target=atender_cliente,
                                        args=(conn, addr), daemon=True)
                hilo.start()
            else:
                log(f"[RECHAZADO] {addr}: demasiadas conexiones")
                enviar(conn, construir_trama("STATUS", "ERROR",
                                             "Demasiadas conexiones. Intentalo mas tarde"))
                conn.close()
    except KeyboardInterrupt:
        log("[STOP] WM_Central detenido")
    finally:
        server.close()
        interfaz.terminar()


if __name__ == "__main__":
    start()
