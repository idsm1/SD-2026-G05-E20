"""
WM_WS_E - Engine de la estación de riego.

Uso:  python WM_WS_E.py <ip_broker> <puerto_broker> <ip_monitor> <puerto_monitor>
      python WM_WS_E.py localhost 9092 localhost 6000

Qué hace:
  1. Se conecta a su monitor. El monitor le envía su ID y su clave de cifrado:
         ID#WS-04#<clave>      (y CLAVE#<clave> cuando cambia; vacía si Central la revoca)
  2. Responde a cada SALUD del monitor con OK, o con KO si hay una fuga simulada.
  3. KAFKA: escucha las órdenes de Central (wm.ordenes) que son para su estación:
         START     -> abre la electroválvula y empieza a regar
         STOP      -> para el riego
         BLOQUEAR  -> para el riego y queda fuera de servicio
         ACTIVAR   -> vuelve a estar disponible
         DENEGADO  -> Central ha denegado el riego que se pidió desde este menú
     Mientras riega, envía cada segundo el caudal y el volumen (wm.telemetria).
     Al terminar, envía el resumen del riego (wm.eventos_ws).
  4. Menú por teclado: simular/arreglar una fuga, pedir un riego a Central, parar el riego
     y simular una clave de cifrado incorrecta (para probar el error y la recuperación).
  5. Si el monitor se cae, para el riego, la estación queda AVERIADA (no admite riegos,
     ni siquiera desde su menú) y reintenta conectar cada 3 s.

RELEASE 2 - CIFRADO: todo lo que se manda a Central por Kafka va cifrado con la clave de
la estación: {"ws": ID, "cifrado": "<texto cifrado>"}, y las órdenes de Central llegan
igual. Si una orden no se puede descifrar -> "Mensajes con WM_Central no comprensibles" y
se avisa a Central (ese aviso va sin cifrar, no lleva nada secreto).
"""

import json
import os
import random
import socket
import sys
import threading
import time
import uuid
from datetime import datetime

from config import (TOPIC_SOLICITUDES, TOPIC_ORDENES, TOPIC_TELEMETRIA, TOPIC_EVENTOS_WS,
                    DISPONIBLE, REGANDO, FUGA, FUERA_SERVICIO, DESCONECTADA,
                    crear_topics, crear_productor, crear_consumidor, ESPERA)
from protocolo import enviar, recibir, separar_trama
import seguridad


if len(sys.argv) < 5:
    print("Uso: python WM_WS_E.py <ip_broker> <puerto_broker> <ip_monitor> <puerto_monitor>")
    sys.exit(1)

BROKER = f"{sys.argv[1]}:{sys.argv[2]}"
MONITOR = sys.argv[3]
P_MONITOR = int(sys.argv[4])

CAUDAL_MIN = 5.0       # L/min
CAUDAL_MAX = 10.0
ESPERA_CENTRAL = ESPERA    # s que esperamos la respuesta de Central a una petición de riego

id_estacion = None
salud_ok = True               # False = fuga simulada (se responde KO al monitor)
bloqueada = False             # Central nos ha puesto "Fuera de servicio"
monitor_conectado = False
regando = False
riego_id_actual = None        # id del riego en curso (para ignorar órdenes repetidas)
motivo_parada = None
fin_riego = threading.Event() # se activa para cortar el riego antes de tiempo
lock = threading.Lock()
productor = None              # productor de Kafka
kafka_listo = threading.Event()        # se activa cuando ya escuchamos las órdenes
solicitud_pendiente = None    # id de la petición de riego hecha desde el menú
respuesta_central = threading.Event()  # se activa cuando Central contesta a esa petición
clave = None                  # clave de cifrado simétrico (nos la pasa el monitor)
clave_buena = None            # la clave real mientras se simula una clave incorrecta
error_clave = False           # True mientras no entendemos las órdenes de Central


def mi_ip():
    """IP de este equipo hacia el broker (para la auditoría de Central)."""
    try:
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        s.connect((BROKER.rsplit(":", 1)[0], 9))      # no se envía nada, solo elige la ruta
        ip = s.getsockname()[0]
        s.close()
        return ip
    except OSError:
        return None


def estado_act():
    """Estado actual de la estación. Llamar CON el lock cogido."""
    if not monitor_conectado:
        return DESCONECTADA
    if not salud_ok:
        return FUGA
    if bloqueada:
        return FUERA_SERVICIO
    if regando:
        return REGANDO
    return DISPONIBLE


# ------------------------------------------------------------- KAFKA: ENVIAR

def publicar(topic, mensaje, cifrado=True):
    """Envía un mensaje a Kafka (la clave es el ID de la estación), cifrado con la clave
    de la estación. Devuelve True si se ha enviado bien."""
    if productor is None:
        print(f"[KAFKA] Sin conexión con el broker: no se puede enviar a {topic}")
        return False
    if cifrado:
        if clave is None:
            print("[CIFRADO] *** Sin clave de cifrado: la estación tiene que autenticarse "
                  "en WM_Central (menú del monitor). No se envía nada ***")
            return False
        mensaje = {"ws": id_estacion, "cifrado": seguridad.cifrar(clave, mensaje)}
    try:
        productor.send(topic, key=id_estacion, value=mensaje)
        productor.flush()
        return True
    except Exception as e:
        print(f"[KAFKA] Error enviando a {topic}: {e}")
        return False


def avisar_clave():
    """Con una clave nueva, se lo decimos a Central (cifrado): si Central lo descifra, las
    claves coinciden; si no, Central muestra el error en el momento."""
    if clave is not None and productor is not None:
        publicar(TOPIC_EVENTOS_WS, {"tipo": "CLAVE_OK", "ws": id_estacion})


def poner_clave(nueva, origen):
    """Cambia la clave de cifrado (la manda el monitor)."""
    global clave, clave_buena
    with lock:
        clave = nueva
        clave_buena = None           # si se estaba simulando una clave mala, se olvida
    if nueva:
        print(f"\n[CIFRADO] Clave de cifrado {origen}")
        avisar_clave()
        if kafka_listo.is_set():
            enviar_riego_pendiente()     # por si quedó un riego sin enviar por falta de clave
    else:
        print("\n[CIFRADO] *** WM_Central ha revocado la clave de cifrado: estación fuera de "
              "servicio hasta que el monitor se vuelva a autenticar ***")


def fichero_riego():
    return f"riego_{id_estacion}.json"


def guardar_riego_en_curso(datos):
    try:
        with open(fichero_riego(), "w", encoding="utf-8") as f:
            json.dump(datos, f)
    except OSError as e:
        print(f"[RIEGO] No se ha podido guardar el riego en disco: {e}")


def borrar_riego_en_curso():
    try:
        os.remove(fichero_riego())
    except OSError:
        pass


def enviar_riego_pendiente():
    """Al arrancar: si quedó un riego a medias (el engine se cayó), se manda su resumen."""
    if not os.path.exists(fichero_riego()):
        return
    try:
        with open(fichero_riego(), encoding="utf-8") as f:
            datos = json.load(f)
    except (OSError, ValueError):
        borrar_riego_en_curso()
        return
    print(f"\n[RIEGO] Había un riego sin terminar (operario {datos['fo']}): "
          f"{datos['volumen']:.1f} L en {datos['segundos']} s. Se envía el resumen a Central")
    enviado = publicar(TOPIC_EVENTOS_WS, {"tipo": "FIN_RIEGO", "ws": id_estacion,
                                          "riego_id": datos["riego_id"], "fo": datos["fo"],
                                          "inicio": datos["inicio"], "volumen": datos["volumen"],
                                          "duracion": datos["segundos"],
                                          "motivo": "Averia del engine"})
    if enviado:
        borrar_riego_en_curso()


# ------------------------------------------------------------------ RIEGO

def regar(operario, duracion, riego_id):
    """Empieza un riego en un hilo aparte. Devuelve None si ha ido bien o el motivo del error."""
    global regando, riego_id_actual
    with lock:
        estado = estado_act()
        if estado != DISPONIBLE:
            return f"La estación está en estado {estado}"
        regando = True
        riego_id_actual = riego_id
        fin_riego.clear()
        hilo = threading.Thread(target=riego, args=(operario, duracion, riego_id), daemon=True)
        hilo.start()
    return None


def parar_riego(motivo):
    """Corta el riego en curso. Devuelve False si no se estaba regando."""
    global motivo_parada
    with lock:
        if not regando:
            return False
        motivo_parada = motivo
    fin_riego.set()
    return True


def riego(operario, duracion, riego_id):
    """Hilo del riego: cada segundo mide el caudal y se lo manda a Central."""
    global regando, riego_id_actual
    print(f"\n[RIEGO] Electroválvula ABIERTA | operario {operario} | límite: {duracion} s")

    volumen = 0.0
    inicio = time.time()
    hora_inicio = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    motivo = "Fin de tiempo"
    en_curso = {"riego_id": riego_id, "fo": operario, "inicio": hora_inicio, "volumen": 0.0, "segundos": 0}
    guardar_riego_en_curso(en_curso)

    while True:
        if fin_riego.wait(timeout=1):       # espera 1 s o hasta que nos paren
            with lock:
                motivo = motivo_parada
            break

        caudal = random.uniform(CAUDAL_MIN, CAUDAL_MAX)
        volumen = volumen + caudal / 60     # L/min -> litros en 1 segundo
        transcurrido = int(time.time() - inicio)

        en_curso["volumen"] = round(volumen, 2)
        en_curso["segundos"] = transcurrido
        guardar_riego_en_curso(en_curso)
        print(f"[RIEGO] {caudal:5.1f} L/min | {volumen:6.1f} L | {transcurrido}/{duracion} s")
        publicar(TOPIC_TELEMETRIA, {"ws": id_estacion, "riego_id": riego_id, "fo": operario,
                                    "caudal": round(caudal, 2), "volumen": round(volumen, 2),
                                    "segundos": transcurrido, "duracion": duracion,
                                    "hora": time.time()})

        if transcurrido >= duracion:
            break

    duracion_real = int(time.time() - inicio)
    with lock:
        regando = False
        riego_id_actual = None
    print(f"[RIEGO] Electroválvula CERRADA ({motivo}) | {volumen:.1f} L en {duracion_real} s")

    enviado = publicar(TOPIC_EVENTOS_WS, {"tipo": "FIN_RIEGO", "ws": id_estacion, "riego_id": riego_id, "fo": operario,
                                          "inicio": hora_inicio, "volumen": round(volumen, 2), "duracion": duracion_real, "motivo": motivo})
    if enviado:
        borrar_riego_en_curso()     # si no se pudo enviar, se queda para el próximo arranque


# ------------------------------------------------------ KAFKA: ÓRDENES

def procesar_orden(orden):
    """Ejecuta una orden de Central dirigida a esta estación (o a todas, ws = '*')."""
    global bloqueada
    tipo = orden["tipo"]

    if tipo == "START":
        with lock:
            repetida = orden["riego_id"] == riego_id_actual
        if repetida:
            return
        print(f"\n[CENTRAL] Orden de riego: operario {orden['fo']}, {orden['duracion']} s")
        error = regar(orden["fo"], int(orden["duracion"]), orden["riego_id"])
        if error:
            print(f"[CENTRAL] No se puede regar: {error}")
            publicar(TOPIC_EVENTOS_WS, {"tipo": "RECHAZADO", "ws": id_estacion,
                                        "riego_id": orden["riego_id"], "fo": orden["fo"],
                                        "motivo": error})

    elif tipo == "STOP":
        print("\n[CENTRAL] Orden de parar el riego")
        parar_riego("Parado desde Central")

    elif tipo == "BLOQUEAR":
        print("\n[CENTRAL] *** Estación BLOQUEADA: Fuera de servicio ***")
        with lock:
            bloqueada = True
        parar_riego("Estacion bloqueada por Central")

    elif tipo == "ACTIVAR":
        print("\n[CENTRAL] Estación ACTIVADA: vuelve a estar disponible")
        with lock:
            bloqueada = False

    elif tipo == "DENEGADO":
        print(f"\n[CENTRAL] Riego DENEGADO: {orden['motivo']}")

    # Si es la respuesta a la petición que hicimos desde el menú, despertamos al menú
    if orden.get("riego_id") is not None and orden["riego_id"] == solicitud_pendiente:
        respuesta_central.set()


def conectar_kafka():
    """Se conecta al broker. Si no está, reintenta cada 5 s."""
    global productor
    while True:
        try:
            crear_topics(BROKER)
            productor = crear_productor(BROKER)
            # Cada estación tiene su propio grupo: así TODAS reciben las órdenes
            # (luego cada una se queda solo con las suyas)
            consumidor = crear_consumidor(BROKER, [TOPIC_ORDENES],
                                          f"engine-{id_estacion}", "latest")
            return consumidor
        except Exception as e:
            print(f"[KAFKA] Broker {BROKER} no disponible ({e}). Reintento en 5 s")
            time.sleep(5)


def abrir_orden(valor):
    """Descifra una orden de Central. Si no se puede, avisa (una vez) y devuelve None."""
    global error_clave
    try:
        if clave is None or "cifrado" not in valor:
            raise seguridad.MensajeIlegible("sin clave o mensaje sin cifrar")
        orden = seguridad.descifrar(clave, valor["cifrado"])
    except seguridad.MensajeIlegible:
        if not error_clave:
            error_clave = True
            print("\n[CIFRADO] *** Mensajes con WM_Central no comprensibles "
                  "(la clave de cifrado no coincide) ***")
            # Aviso sin cifrar (no lleva nada secreto) para que Central lo muestre
            publicar(TOPIC_EVENTOS_WS, {"tipo": "ERROR_CLAVE", "ws": id_estacion}, cifrado=False)
        return None
    if error_clave:
        error_clave = False
        print("\n[CIFRADO] Comunicación con WM_Central restablecida: las claves coinciden")
    return orden


def escuchar_ordenes():
    """Hilo que lee las órdenes de Central y se queda solo con las de esta estación."""
    consumidor = conectar_kafka()
    while True:
        try:
            lotes = consumidor.poll(timeout_ms=1000, max_records=1)
        except Exception as e:
            print(f"[KAFKA] Sin conexión con el broker ({e}). Reintento en 5 s")
            time.sleep(5)
            continue
        if not kafka_listo.is_set() and consumidor.assignment():
            print(f"[KAFKA] Conectado al broker {BROKER}, esperando órdenes de Central")
            kafka_listo.set()
        for mensajes in lotes.values():
            for msg in mensajes:
                if msg.value.get("ws") != id_estacion:
                    continue                       # es para otra estación
                orden = abrir_orden(msg.value)
                if orden is None:
                    continue
                try:
                    procesar_orden(orden)
                except (KeyError, ValueError, TypeError) as e:
                    print(f"[KAFKA] Orden mal formada ({e})")
        if lotes:
            try:
                consumidor.commit()
            except Exception as e:
                print(f"[KAFKA] No se ha podido confirmar el mensaje ({e})")


def pedir_riego():
    """Riego pedido por un operario en el menú de la estación: se pide a Central,
    que comprueba todo y, si está bien, nos manda la orden START."""
    global solicitud_pendiente
    with lock:
        estado = estado_act()
    if estado == DESCONECTADA:
        print("*** Estación AVERIADA: sin conexión con el monitor. No se admiten riegos ***")
        return
    operario = input("ID del operario (ej: FO-12): ").strip().upper()
    try:
        duracion = int(input("Duración del riego en segundos: ").strip())
    except ValueError:
        print("La duración tiene que ser un número")
        return

    solicitud_pendiente = str(uuid.uuid4())[:8]
    respuesta_central.clear()
    if not publicar(TOPIC_SOLICITUDES, {"id": solicitud_pendiente, "fo": operario,
                                        "ws": id_estacion, "duracion": duracion, "origen": "WS",
                                        "hora": time.time(), "ip": mi_ip()}):
        solicitud_pendiente = None
        return
    print(f"Petición enviada a Central. Esperando respuesta (máx. {ESPERA_CENTRAL} s)...")

    if not respuesta_central.wait(timeout=ESPERA_CENTRAL):
        print("*** Imposible conectar con WM_Central ***")
    solicitud_pendiente = None


def conectar_mon():
    """Se conecta al monitor y espera a que le diga su ID y su clave. Reintenta cada 3 s.
    Devuelve (conexión, ID, clave) - la clave puede ser None si aún no está autenticado."""
    while True:
        try:
            conn = socket.create_connection((MONITOR, P_MONITOR), timeout=5)
            conn.settimeout(None)
            print(f"[MONITOR] Conectado a {MONITOR}:{P_MONITOR}, esperando ID...")
            trama = recibir(conn)
            campos = separar_trama(trama) if trama else []
            if len(campos) == 3 and campos[0] == "ID" and campos[1]:
                return conn, campos[1], campos[2] or None
            print(f"[MONITOR] Respuesta inesperada: {trama}")
            conn.close()
        except OSError as e:
            print(f"[MONITOR] No disponible en {MONITOR}:{P_MONITOR} ({e}). Reintento en 3 s")
        time.sleep(3)


def atender_mon(conn):
    """Responde a los SALUD del monitor hasta que se corte la conexión."""
    try:
        while True:
            trama = recibir(conn)
            if trama is None:
                break
            if trama.strip().upper() == "SALUD":
                with lock:
                    respuesta = "OK" if salud_ok else "KO"
                enviar(conn, respuesta)
            elif trama.startswith("CLAVE#"):
                poner_clave(trama[len("CLAVE#"):] or None, "nueva recibida del monitor")
    except OSError:
        pass
    finally:
        conn.close()


def monitor(conn):
    """Hilo que mantiene la conexión con el monitor (y la recupera si se cae)."""
    global monitor_conectado
    while True:
        with lock:
            monitor_conectado = True
        atender_mon(conn)
        with lock:
            monitor_conectado = False
        print("\n[MONITOR] Conexión perdida. *** Estación AVERIADA ***: se para el riego "
              "y no se admiten riegos hasta que vuelva el monitor")
        parar_riego("Sin conexion con el monitor")

        conn, nuevo_id, nueva_clave = conectar_mon()
        if nuevo_id != id_estacion:
            print(f"[MONITOR] AVISO: el monitor dice ser {nuevo_id}; seguimos como {id_estacion}")
        print("[MONITOR] Reconectado")
        if nueva_clave != clave:
            poner_clave(nueva_clave, "recibida del monitor")


def cambiar_fuga():
    """Simula una fuga (el monitor recibirá KO) o la arregla."""
    global salud_ok
    with lock:
        salud_ok = not salud_ok
        hay_fuga = not salud_ok
    if hay_fuga:
        print("*** FUGA SIMULADA: el monitor recibirá KO ***")
        if parar_riego("FUGA"):
            print("El riego se corta inmediatamente por la fuga")
    else:
        print("Fuga arreglada: el monitor vuelve a recibir OK")


def simular_clave_incorrecta():
    """Opción 5: cambia la clave SOLO en este extremo (o la restaura) para probar que
    Central y el Front muestran el error y que el sistema se recupera."""
    global clave, clave_buena
    with lock:
        if clave is None and clave_buena is None:
            print("No hay clave de cifrado (la estación no está autenticada)")
            return
        if clave_buena is None:
            clave_buena = clave
            clave = seguridad.nueva_clave()
            texto = "*** Clave INCORRECTA puesta en el engine (solo aquí) ***"
        else:
            clave = clave_buena
            clave_buena = None
            texto = "Clave correcta restaurada en el engine"
    print(f"[CIFRADO] {texto}")
    avisar_clave()


def menu():
    while True:
        with lock:
            estado = estado_act()
        if estado == DESCONECTADA:
            estado = "AVERIADA (sin conexión con el monitor)"
        cifrado = ("SIN CLAVE" if clave is None else
                   "CLAVE INCORRECTA (simulada)" if clave_buena is not None else "ok")
        print(f"\n--- {id_estacion} | estado: {estado} | cifrado: {cifrado} ---")
        print("1. Simular fuga / arreglar fuga")
        print("2. Pedir un riego (operario en la estación)")
        print("3. Parar riego")
        print("4. Salir")
        print("5. Simular clave de cifrado incorrecta / restaurarla")
        opcion = input("> ").strip()

        if opcion == "1":
            cambiar_fuga()
        elif opcion == "2":
            pedir_riego()
        elif opcion == "3":
            if not parar_riego("Parada manual en la estacion"):
                print("No se está regando")
        elif opcion == "4":
            break
        elif opcion == "5":
            simular_clave_incorrecta()
        else:
            print("Opción no válida")
 

def main():
    global id_estacion, clave
    conn, id_estacion, clave = conectar_mon()
    print(f"[MONITOR] Soy la estación {id_estacion}"
          f"{'' if clave else ' (todavía sin clave de cifrado: el monitor no está autenticado)'}")

    threading.Thread(target=monitor, args=(conn,), daemon=True).start()
    threading.Thread(target=escuchar_ordenes, daemon=True).start()

    print(f"[KAFKA] Conectando con el broker {BROKER}...")
    try:
        # No enseñamos el menú hasta poder recibir órdenes.
        # (wait con timeout dentro de un bucle para que Ctrl+C funcione en Windows)
        while not kafka_listo.wait(timeout=0.5):
            pass
        avisar_clave()
        enviar_riego_pendiente()
        menu()
    except (KeyboardInterrupt, EOFError):
        pass
    print("\n[STOP] Engine detenido")


if __name__ == "__main__":
    main()
