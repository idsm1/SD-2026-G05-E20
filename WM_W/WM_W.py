"""
WM_W - Weather Control Office (oficina meteorológica).

Uso:  python WM_W.py <url_api_central>
      python WM_W.py http://localhost:8000
      python WM_W.py http://16.170.227.94:8000

Qué hace:
  1. Sabe en qué ciudad está cada estación (fichero ciudades.json). Se puede cambiar
     desde el menú o editando el fichero, en cualquier momento y sin reiniciar nada.
  2. Cada 4 segundos consulta a OpenWeather (API REST de terceros) el clima de cada ciudad.
  3. Hay ALERTA si la temperatura es menor de 0 ºC o si llueve.
  4. Se lo cuenta a WM_Central a través de API_Central (nuestra API REST):
         PUT <url_api_central>/api/clima/<ID_ESTACION>
         {"ciudad", "temperatura", "descripcion", "llueve", "alerta", "error"}
     Se envía en cada consulta (así el Front tiene la temperatura al momento). API_Central
     se encarga de avisar a Central solo cuando la alerta empieza o se cancela.

Configuración (nada va escrito en el código):
  - API key de OpenWeather: fichero wm_w_config.json, o la opción 3 del menú
    (se guarda en ese fichero).
  - Dirección de API_Central: argumento al arrancar, o la opción 4 del menú.
  - wm_w_config.json NO se sube a GitHub (está en el .gitignore): lleva la API key.
"""

import json
import os
import sys
import threading
import time

import requests

# ---------------------------------------------------------- CONFIGURACIÓN

FICHERO_CIUDADES = "ciudades.json"
FICHERO_CONFIG = "wm_w_config.json"

# Se puede cambiar con una variable de entorno (lo usamos para probar con un servidor falso)
URL_OPENWEATHER = os.environ.get("OPENWEATHER_URL",
                                 "https://api.openweathermap.org/data/2.5/weather")
INTERVALO = 4              # s entre consultas
TIMEOUT = 3                # s máximos de espera en cada petición HTTP
TEMP_HELADA = 0.0          # por debajo de esto hay alerta
CLIMA_LLUVIA = ("Rain", "Drizzle", "Thunderstorm")   # valores de weather[0].main que son lluvia

api_key = ""
api_central = sys.argv[1] if len(sys.argv) > 1 else ""
ultimo_clima = {}          # ID_ESTACION -> último resultado (para el menú "ver clima")
api_central_ok = True
lock = threading.Lock()


# --------------------------------------------------- FICHEROS DE CONFIGURACIÓN

def leer_json(nombre, por_defecto):
    try:
        with open(nombre, encoding="utf-8") as f:
            return json.load(f)
    except (OSError, ValueError):
        return por_defecto


def guardar_json(nombre, datos):
    with open(nombre, "w", encoding="utf-8") as f:
        json.dump(datos, f, indent=2, ensure_ascii=False)


def cargar_config():
    """Lee la API key y la dirección de API_Central (el argumento tiene prioridad)."""
    global api_key, api_central
    config = leer_json(FICHERO_CONFIG, {})
    api_key = config.get("api_key", "")
    if not api_central:
        api_central = config.get("api_central", "http://localhost:8000")


def guardar_config():
    guardar_json(FICHERO_CONFIG, {"api_key": api_key, "api_central": api_central})


def leer_ciudades():
    """{ID_ESTACION: ciudad}. Se lee en CADA vuelta: si alguien edita el fichero a mano,
    el cambio se nota a los 4 segundos sin reiniciar."""
    return leer_json(FICHERO_CIUDADES, {})


# ------------------------------------------------------------- OPENWEATHER

def consultar_clima(ciudad):
    """Pregunta a OpenWeather el clima actual de una ciudad.
    Devuelve (temperatura, descripcion, llueve, error). Si falla, error dice por qué."""
    parametros = {"q": ciudad, "appid": api_key, "units": "metric", "lang": "es"}
    try:
        r = requests.get(URL_OPENWEATHER, params=parametros, timeout=TIMEOUT)
    except requests.RequestException:
        return None, None, False, "Imposible acceder al clima. Conexión con OpenWeather no disponible."

    if r.status_code == 404:
        return None, None, False, f"No existe la ciudad '{ciudad}'"
    if r.status_code != 200:
        return None, None, False, f"Error {r.status_code} de OpenWeather"

    datos = r.json()
    temperatura = datos["main"]["temp"]
    principal = datos["weather"][0]["main"]            # ej: "Clear", "Rain", "Snow"
    descripcion = datos["weather"][0].get("description", principal)
    llueve = principal in CLIMA_LLUVIA or "rain" in datos
    return temperatura, descripcion, llueve, None


# ------------------------------------------------------------- API_CENTRAL

def avisar_api_central(ws, datos):
    """PUT /api/clima/<ws> con el clima de una estación. Devuelve True si ha ido bien."""
    global api_central_ok
    try:
        r = requests.put(f"{api_central}/api/clima/{ws}", json=datos, timeout=TIMEOUT)
        ok = r.status_code in (200, 201)
        if not ok:
            print(f"\n[API_CENTRAL] Ha respondido {r.status_code}: {r.text[:120]}")
    except requests.RequestException:
        ok = False

    if not ok and api_central_ok:
        print(f"\n*** Imposible conectar con API_Central ({api_central}). Se reintenta cada {INTERVALO} s ***")
    elif ok and not api_central_ok:
        print("\n[API_CENTRAL] Conexión con API_Central restablecida")
    api_central_ok = ok
    return ok


# ------------------------------------------------------------- BUCLE PRINCIPAL

def una_vuelta():
    """Consulta el clima de todas las estaciones y se lo manda a API_Central."""
    ciudades = leer_ciudades()
    consultadas = {}          # si varias estaciones están en la misma ciudad, se pregunta una vez
                              # (el plan gratis de OpenWeather solo deja 60 consultas por minuto)

    for ws, ciudad in ciudades.items():
        if ciudad not in consultadas:
            consultadas[ciudad] = consultar_clima(ciudad)
        temperatura, descripcion, llueve, error = consultadas[ciudad]

        with lock:
            anterior = ultimo_clima.get(ws, {})
        if error:
            alerta = anterior.get("alerta", False)    # sin datos nuevos, mantenemos lo que había
        else:
            alerta = temperatura < TEMP_HELADA or llueve

        datos = {"ciudad": ciudad, "temperatura": temperatura, "descripcion": descripcion,
                 "llueve": llueve, "alerta": alerta, "error": error}

        # Avisamos por pantalla solo cuando algo cambia (si no, sería cada 4 s)
        if not error and alerta and not anterior.get("alerta"):
            motivo = "lluvia" if llueve else f"{temperatura:.1f} ºC"
            print(f"\n[ALERTA] {ws} ({ciudad}): {motivo}. Se avisa a Central")
        elif not error and not alerta and anterior.get("alerta"):
            print(f"\n[ALERTA CANCELADA] {ws} ({ciudad}): {temperatura:.1f} ºC, {descripcion}")
        elif error and error != anterior.get("error"):
            print(f"\n[CLIMA] {ws} ({ciudad}): {error}")
        elif not error and anterior.get("error"):
            print(f"\n[CLIMA] {ws} ({ciudad}): clima disponible de nuevo")

        with lock:
            ultimo_clima[ws] = datos
        avisar_api_central(ws, datos)


def vigilar_clima():
    """Hilo: una vuelta cada INTERVALO segundos."""
    while True:
        try:
            if api_key:
                una_vuelta()
        except Exception as e:          # que un fallo raro no pare la vigilancia
            print(f"\n[ERROR] {e}")
        time.sleep(INTERVALO)


# ------------------------------------------------------------------- MENÚ

def ver_clima():
    ciudades = leer_ciudades()
    with lock:
        copia = dict(ultimo_clima)
    print(f"\n  {'ESTACION':<9} {'CIUDAD':<16} {'TEMP':>8}  {'TIEMPO':<22} ESTADO")
    for ws in sorted(ciudades):
        d = copia.get(ws)
        if d is None:
            print(f"  {ws:<9} {ciudades[ws]:<16} {'--':>8}  {'(sin consultar todavía)':<22}")
        elif d["error"]:
            print(f"  {ws:<9} {ciudades[ws]:<16} {'--':>8}  {'':<22} {d['error']}")
        else:
            estado = "ALERTA" if d["alerta"] else "OK"
            print(f"  {ws:<9} {ciudades[ws]:<16} {d['temperatura']:6.1f} ºC  "
                  f"{d['descripcion'][:22]:<22} {estado}")
    print(f"\n  API_Central ({api_central}): {'OK' if api_central_ok else 'NO DISPONIBLE'}")


def cambiar_ciudad():
    ws = input("Estación (ej: WS-01): ").strip().upper()
    if not ws:
        return
    ciudad = input("Ciudad (ej: Alicante, Moscow, London). Vacío = quitar la estación: ").strip()
    ciudades = leer_ciudades()
    if ciudad:
        ciudades[ws] = ciudad
        print(f"{ws} está ahora en {ciudad}. Se consultará en la próxima vuelta (máx. {INTERVALO} s)")
    elif ws in ciudades:
        del ciudades[ws]
        print(f"{ws} ya no se vigila")
    guardar_json(FICHERO_CIUDADES, ciudades)


def cambiar_api_key():
    global api_key
    nueva = input("Nueva API key de OpenWeather: ").strip()
    if nueva:
        api_key = nueva
        guardar_config()
        print("API key guardada en " + FICHERO_CONFIG)


def cambiar_api_central():
    global api_central
    nueva = input("Dirección de API_Central (ej: http://16.170.227.94:8000): ").strip().rstrip("/")
    if nueva:
        api_central = nueva
        guardar_config()
        print(f"Ahora se avisa a {api_central}")


def menu():
    while True:
        print("\n--- WM_W · Weather Control Office ---")
        print("1. Ver clima de las estaciones")
        print("2. Cambiar la ciudad de una estación")
        print("3. Cambiar la API key de OpenWeather")
        print("4. Cambiar la dirección de API_Central")
        print("5. Salir")
        opcion = input("> ").strip()
        if opcion == "1":
            ver_clima()
        elif opcion == "2":
            cambiar_ciudad()
        elif opcion == "3":
            cambiar_api_key()
        elif opcion == "4":
            cambiar_api_central()
        elif opcion == "5":
            break
        elif opcion:
            print("Opción no válida")


# ------------------------------------------------------------------ MAIN

def main():
    global api_central
    cargar_config()
    api_central = api_central.rstrip("/")
    print(f"[WM_W] API_Central: {api_central}")
    print(f"[WM_W] Estaciones vigiladas: {leer_ciudades()}")
    if not api_key:
        print("*** Falta la API key de OpenWeather: ponla con la opción 3 del menú ***")
    threading.Thread(target=vigilar_clima, daemon=True).start()
    try:
        menu()
    except (KeyboardInterrupt, EOFError):
        pass
    print("\n[STOP] WM_W detenido")


if __name__ == "__main__":
    main()