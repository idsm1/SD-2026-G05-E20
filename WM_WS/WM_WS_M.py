"""
WM_WS_M - Monitor de la estación de riego.

Uso:  python WM_WS_M.py <puerto_para_engine> <ip_central> <puerto_central> <ID> [ubicacion...]
      python WM_WS_M.py 6001 localhost 5050 WS-01 River Park

      (si no se indica la ubicación se pide por teclado)

Dirección y clave de la API de WM_Registry (no van en el código), por orden de prioridad:
  - variables de entorno WM_REGISTRY (ej: https://16.170.227.94:8443) y WM_REGISTRY_KEY
  - el fichero registry.json de esta carpeta: {"url": "...", "api_key": "..."}
  - la opción 5 del menú (lo guarda en registry.json)

Qué hace:
  1. MENÚ: darse de alta en WM_Registry por HTTPS y recibir el TOKEN (credencial caducable).
     El token se guarda en credenciales_<ID>.json para no tener que registrarse cada vez.
  2. Se conecta a WM_Central por un socket cifrado con TLS y se autentica:
         REGISTRO#<ID>#<UBICACION>#<TOKEN>
     Central responde STATUS#OK#<texto>#<CLAVE>: la clave de cifrado simétrico de ESTA
     estación, que el monitor le pasa a su Engine (el Engine cifra con ella todo lo que
     manda a Central por Kafka). Esa conexión con Central se queda ABIERTA.
  3. Abre un servidor en <puerto_para_engine> y espera a que se conecte su Engine.
     Le envía su ID y su clave:   ID#WS-01#<clave>      (y CLAVE#<clave> si cambia)
  4. Cada segundo le pregunta:  SALUD   -> el Engine responde OK o KO
  5. Si responde KO, no responde en 3 s o se desconecta  -> FUGA#WS-01 a Central
     Cuando vuelve a responder OK                         -> RECUPERADA#WS-01 a Central
  6. Cada 5 s envía PING#WS-01 a Central (latido). Si Central se ha caído, se reconecta y se
     vuelve a autenticar sola. Si Central ha REVOCADO las claves, la estación se queda fuera
     de servicio hasta que se elija "Volver a autenticarse" en el menú (opción 2).
"""

import json
import os
import socket
import sys
import threading
import time
import urllib.error
import urllib.request

import seguridad
from protocolo import enviar, recibir, construir_trama, separar_trama

# ---------------------------------------------------------- CONFIGURACIÓN

if len(sys.argv) < 5:
    print("Uso: python WM_WS_M.py <puerto_para_engine> <ip_central> <puerto_central> <ID> [ubicacion]")
    sys.exit(1)

PUERTO_ENGINE = int(sys.argv[1])
CENTRAL = sys.argv[2]
P_CENTRAL = int(sys.argv[3])
ID_ESTACION = sys.argv[4].upper()
UBICACION = ' '.join(sys.argv[5:]) if len(sys.argv) > 5 else None

INTERVALO_SALUD = 1      # segundos entre comprobaciones
TIMEOUT_SALUD = 3        # segundos que esperamos la respuesta del engine
INTERVALO_LATIDO = 5     # segundos entre PING a Central
FICHERO_REGISTRY = "registry.json"
FICHERO_CREDENCIALES = f"credenciales_{ID_ESTACION}.json"

registry_url = ""        # https://IP:8443
registry_key = ""        # clave de la API de WM_Registry
token = None             # credencial que da WM_Registry
token_caduca = None
clave = None             # clave de cifrado simétrico que da WM_Central (None = no tenemos)
revocada = False         # Central nos ha revocado las claves: hay que reautenticarse a mano

conn_central = None      # socket TLS con WM_Central (None = no conectados/autenticados)
en_fuga = False          # último estado que hemos comunicado a Central
lock_central = threading.RLock()     # el socket de Central lo usan varios hilos
reintentar = threading.Event()       # el menú avisa al hilo de Central de que lo intente ya


# ------------------------------------------------- FICHEROS DE CONFIGURACIÓN

def leer_json(nombre):
    try:
        with open(nombre, encoding="utf-8") as f:
            return json.load(f)
    except (OSError, ValueError):
        return {}


def guardar_json(nombre, datos):
    with open(nombre, "w", encoding="utf-8") as f:
        json.dump(datos, f, indent=2)
    try:
        os.chmod(nombre, 0o600)        # solo lo puede leer este usuario (lleva secretos)
    except OSError:
        pass


def cargar_configuracion():
    global registry_url, registry_key, token, token_caduca
    fichero = leer_json(FICHERO_REGISTRY)
    registry_url = os.environ.get("WM_REGISTRY") or fichero.get("url", "")
    registry_key = os.environ.get("WM_REGISTRY_KEY") or fichero.get("api_key", "")
    credenciales = leer_json(FICHERO_CREDENCIALES)
    token = credenciales.get("token")
    token_caduca = credenciales.get("caduca")


# --------------------------------------------------------- WM_REGISTRY (HTTPS)

class RegistryNoResponde(Exception):
    pass


def llamar_registry(metodo, ruta, datos=None):
    """Petición HTTPS a la API de WM_Registry. Devuelve (código, respuesta JSON)."""
    if not registry_url.startswith("https://"):
        raise RegistryNoResponde("la dirección de WM_Registry tiene que empezar por https:// "
                                 "(opción 5 del menú)")
    peticion = urllib.request.Request(
        registry_url.rstrip("/") + ruta, method=metodo,
        data=json.dumps(datos).encode() if datos is not None else None,
        headers={"X-API-Key": registry_key, "Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(peticion, context=seguridad.contexto_cliente(),
                                    timeout=10) as r:
            return r.status, json.loads(r.read() or b"{}")
    except urllib.error.HTTPError as e:
        try:
            return e.code, json.loads(e.read() or b"{}")
        except ValueError:
            return e.code, {}
    except (urllib.error.URLError, OSError, ValueError) as e:
        raise RegistryNoResponde(str(getattr(e, "reason", e)))


def alta_registry():
    """Opción 1: alta en WM_Registry. Recibe el token y lo guarda."""
    global token, token_caduca
    try:
        codigo, datos = llamar_registry("PUT", f"/api/estaciones/{ID_ESTACION}",
                                        {"ubicacion": UBICACION})
    except RegistryNoResponde as e:
        print(f"[REGISTRY] *** WM_Registry no responde *** ({e})")
        return
    if codigo not in (200, 201):
        print(f"[REGISTRY] Alta rechazada ({codigo}): {datos.get('error', datos)}")
        return
    token, token_caduca = datos["token"], datos["caduca"]
    guardar_json(FICHERO_CREDENCIALES, {"token": token, "caduca": token_caduca})
    print(f"[REGISTRY] {ID_ESTACION} dada de alta. Token válido hasta {token_caduca}")
    reintentar.set()           # si no estábamos autenticados en Central, que lo intente ya


def baja_registry():
    """Opción 3: baja en WM_Registry. Se borra el token local."""
    global token, token_caduca
    try:
        codigo, datos = llamar_registry("DELETE", f"/api/estaciones/{ID_ESTACION}")
    except RegistryNoResponde as e:
        print(f"[REGISTRY] *** WM_Registry no responde *** ({e})")
        return
    if codigo != 200:
        print(f"[REGISTRY] Baja rechazada ({codigo}): {datos.get('error', datos)}")
        return
    token = token_caduca = None
    try:
        os.remove(FICHERO_CREDENCIALES)
    except OSError:
        pass
    print(f"[REGISTRY] {ID_ESTACION} dada de baja. Para volver a funcionar hay que darse de alta")


# ------------------------------------------------------- CONEXIÓN CENTRAL

def autenticarse(conn):
    """Envía REGISTRO con el token por la conexión TLS. Devuelve (correcto, texto)."""
    global clave, revocada
    enviar(conn, construir_trama("REGISTRO", ID_ESTACION, UBICACION, token or ""))
    respuesta = recibir(conn)
    if respuesta is None:
        raise ConnectionError("Central ha cerrado la conexión sin responder")
    campos = separar_trama(respuesta)
    if len(campos) >= 4 and campos[0] == "STATUS" and campos[1] == "OK":
        clave = campos[3]          # la clave de cifrado de ESTA estación
        revocada = False
        return True, campos[2]
    return False, campos[2] if len(campos) >= 3 else respuesta


def conectar_central():
    """Se conecta a Central por TLS y se autentica. Reintenta cada 3 s si Central no está.
    Si Central rechaza la autenticación, espera a que se arregle desde el menú."""
    global conn_central
    while True:
        if token is None:
            print(f"[CENTRAL] {ID_ESTACION} no tiene credenciales: date de alta en WM_Registry "
                  f"(opción 1 del menú)")
            reintentar.wait()
            reintentar.clear()
            continue
        try:
            crudo = socket.create_connection((CENTRAL, P_CENTRAL), timeout=5)
            conn = seguridad.contexto_cliente().wrap_socket(crudo)     # canal cifrado
            conn.settimeout(15)
            correcto, texto = autenticarse(conn)
        except (OSError, ConnectionError) as e:
            print(f"[CENTRAL] *** Imposible conectar con WM_Central *** "
                  f"({CENTRAL}:{P_CENTRAL}: {e}). Reintento en 3 s")
            reintentar.wait(3)
            reintentar.clear()
            continue

        if correcto:
            conn.settimeout(None)
            with lock_central:
                conn_central = conn
            print(f"[CENTRAL] Autenticada como {ID_ESTACION} -> {texto}. "
                  f"Clave de cifrado recibida")
            return

        conn.close()
        print(f"[CENTRAL] Autenticación rechazada: {texto}")
        if "ya esta conectada" in texto:
            reintentar.wait(5)             # la conexión vieja todavía no ha caducado
        else:
            print("[CENTRAL] Revisa el registro (opción 1 para darte de alta otra vez)")
            reintentar.wait()
        reintentar.clear()


def avisar_central(comando):
    """Envía FUGA, RECUPERADA o PING a Central y lee su respuesta.
    Devuelve la respuesta, o None si no hay conexión (se encarga el hilo de Central)."""
    global conn_central
    mensaje = construir_trama(comando, ID_ESTACION)
    with lock_central:              # mensaje y respuesta tienen que ir juntos
        if conn_central is None:
            return None
        try:
            enviar(conn_central, mensaje)
            respuesta = recibir(conn_central)
        except OSError:
            respuesta = None
        if respuesta is None:
            print("[CENTRAL] *** Imposible conectar con WM_Central ***: conexión perdida")
            conn_central.close()
            conn_central = None
            reintentar.set()
            return None
    if comando != "PING":
        print(f"[CENTRAL] {mensaje} -> {respuesta}")
    return respuesta


def hilo_central():
    """Mantiene la conexión con Central: se autentica, envía el latido y se reconecta."""
    global revocada, clave
    while True:
        if revocada:
            reintentar.wait()              # solo se sale con la opción 2 del menú
            reintentar.clear()
            continue
        conectar_central()
        if en_fuga:                        # Central nos acaba de marcar disponibles
            avisar_central("FUGA")
        while conn_central is not None:
            respuesta = avisar_central("PING")
            if respuesta and respuesta.startswith("STATUS#REVOCADA") and not revocada:
                revocada = True
                clave = None               # el engine se queda sin clave
                print(f"\n[SEGURIDAD] *** WM_Central ha revocado las claves de {ID_ESTACION}. "
                      f"Estación fuera de servicio: elige la opción 2 del menú para volver a "
                      f"autenticarte ***")
            reintentar.wait(INTERVALO_LATIDO)
            reintentar.clear()
            if revocada and conn_central is None:
                break


def reautenticar():
    """Opción 2: volver a autenticarse en Central para obtener claves nuevas."""
    global revocada
    if token is None:
        print("[CENTRAL] Primero hay que darse de alta en WM_Registry (opción 1)")
        return
    with lock_central:
        if conn_central is None:
            revocada = False
            reintentar.set()           # el hilo de Central se conecta y se autentica
            print("[CENTRAL] Conectando con WM_Central para autenticarse...")
            return
        try:
            correcto, texto = autenticarse(conn_central)
        except (OSError, ConnectionError) as e:
            print(f"[CENTRAL] *** Imposible conectar con WM_Central *** ({e})")
            return
    if correcto:
        print(f"[CENTRAL] Autenticada de nuevo -> {texto}. Claves nuevas recibidas")
    else:
        print(f"[CENTRAL] Autenticación rechazada: {texto}")


# -------------------------------------------------------- VIGILAR ENGINE

def actualizar_salud(sana, motivo):
    """Avisa a Central solo cuando cambia el estado (sana <-> fuga)."""
    global en_fuga
    if not sana and not en_fuga:
        en_fuga = True
        print(f"[SALUD] *** AVERIA: {motivo} ***")
        avisar_central("FUGA")
    elif sana and en_fuga:
        en_fuga = False
        print("[SALUD] El engine vuelve a responder OK. Averia resuelta")
        avisar_central("RECUPERADA")


def vigilar_engine(conn, addr):
    """Envía SALUD cada segundo al engine conectado hasta que se desconecte.
    Si la clave de cifrado cambia, se la pasa (CLAVE#<clave>, vacía si está revocada)."""
    print(f"[ENGINE] Conectado desde {addr[0]}:{addr[1]}")
    try:
        clave_enviada = clave
        enviar(conn, construir_trama("ID", ID_ESTACION, clave or ""))
        conn.settimeout(TIMEOUT_SALUD)
        comprobaciones = 0

        while True:
            if clave != clave_enviada:
                clave_enviada = clave
                enviar(conn, construir_trama("CLAVE", clave or ""))
            enviar(conn, "SALUD")
            try:
                respuesta = recibir(conn)
            except socket.timeout:
                actualizar_salud(False, f"el engine no responde en {TIMEOUT_SALUD} s")
                continue

            if respuesta is None:
                break                         # el engine se ha cerrado
            if respuesta == "OK":
                actualizar_salud(True, "")
            else:
                actualizar_salud(False, "el engine ha respondido KO")

            comprobaciones += 1
            if comprobaciones % 30 == 0:      # cada 30 s, para que se vea que sigue vivo
                print(f"[SALUD] {comprobaciones} comprobaciones. Estado: "
                      f"{'FUGA' if en_fuga else 'OK'}")
            time.sleep(INTERVALO_SALUD)
    except OSError:
        pass
    finally:
        conn.close()

    actualizar_salud(False, "el engine se ha desconectado")


def servidor_engine():
    servidor = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    servidor.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    servidor.bind(("0.0.0.0", PUERTO_ENGINE))
    servidor.listen()
    print(f"[ENGINE] Esperando al engine de {ID_ESTACION} en el puerto {PUERTO_ENGINE}...")
    while True:
        conn, addr = servidor.accept()     # un engine cada vez
        vigilar_engine(conn, addr)
        print("[ENGINE] Esperando a que el engine vuelva a conectarse...")


# ------------------------------------------------------------------ MENÚ

def ver_estado():
    print(f"\n  Estación:        {ID_ESTACION} ({UBICACION})")
    print(f"  WM_Registry:     {registry_url or '(sin configurar: opción 5)'}")
    print(f"  Registrada:      {'sí, token válido hasta ' + str(token_caduca) if token else 'NO'}")
    print(f"  WM_Central:      {'conectada y autenticada' if conn_central else 'no conectada'}")
    print(f"  Clave cifrado:   {'REVOCADA por Central' if revocada else ('sí' if clave else 'no')}")
    print(f"  Engine:          {'FUGA / sin respuesta' if en_fuga else 'OK'}")


def configurar_registry():
    global registry_url, registry_key
    url = input(f"Dirección de WM_Registry [{registry_url or 'https://IP:8443'}]: ").strip()
    key = input("Clave de la API de WM_Registry (vacío = no cambiarla): ").strip()
    if url:
        registry_url = url.rstrip("/")
    if key:
        registry_key = key
    guardar_json(FICHERO_REGISTRY, {"url": registry_url, "api_key": registry_key})
    print("[REGISTRY] Configuración guardada en registry.json")


def menu():
    while True:
        print(f"\n--- Monitor {ID_ESTACION} ---")
        print("1. Darse de alta en WM_Registry (obtener credenciales)")
        print("2. Volver a autenticarse en WM_Central (obtener claves nuevas)")
        print("3. Darse de baja en WM_Registry")
        print("4. Ver estado")
        print("5. Configurar WM_Registry (dirección y clave de la API)")
        print("6. Salir")
        opcion = input("> ").strip()
        if opcion == "1":
            alta_registry()
        elif opcion == "2":
            reautenticar()
        elif opcion == "3":
            baja_registry()
        elif opcion == "4":
            ver_estado()
        elif opcion == "5":
            configurar_registry()
        elif opcion == "6":
            break
        elif opcion:
            print("Opción no válida")


# ------------------------------------------------------------------ MAIN

def pedir_campo(texto):
    while True:
        valor = input(texto).strip()
        if not valor:
            print("  El campo no puede estar vacío")
        elif '#' in valor:
            print("  El campo no puede contener el carácter '#'")
        else:
            return valor


def main():
    global UBICACION
    if '#' in ID_ESTACION:
        print("El ID no puede contener el carácter '#'")
        return
    if UBICACION is None:
        UBICACION = pedir_campo("Ubicación (ej: River Park): ")
    cargar_configuracion()

    threading.Thread(target=servidor_engine, daemon=True).start()
    threading.Thread(target=hilo_central, daemon=True).start()
    try:
        time.sleep(0.5)        # que salgan antes los primeros mensajes
        try:
            menu()
        except EOFError:
            # Sin teclado (p. ej. Docker sin -it): el monitor sigue funcionando sin menú
            print("[MENU] Sin entrada por teclado: el menú queda desactivado")
            threading.Event().wait()
    except KeyboardInterrupt:
        pass
    print("\n[STOP] Monitor detenido")
    if conn_central:
        conn_central.close()


if __name__ == "__main__":
    main()
