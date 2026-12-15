"""
bd.py - Base de datos SQLite de WM_Central.

La base de datos es un único archivo (por defecto watermanagement.db).
Se puede cambiar la ruta con la variable de entorno WM_BD
(nos servirá en Railway para guardarla en un volumen).

Tablas:
    estaciones    (id, ubicacion, bloqueada)
    operarios     (id, nombre)
    riegos        (id, estacion, operario, inicio, duracion_s, volumen_l, motivo)
    clima         (ws, ciudad, temperatura, descripcion, alerta, error, actualizado)
    estado_actual (ws, ubicacion, estado, bloqueada, alerta_clima, operario, caudal,
                   volumen, segundos, duracion, actualizado)
    mensajes      (id, hora, origen, texto)
    credenciales  (estacion, token_hash, caduca, creado)       <- las escribe WM_Registry
    claves        (estacion, clave, creada)                    <- las escribe WM_Central
    auditoria     (id, fecha, quien, ip, accion, descripcion)  <- Central y Registry

Release 2: la base de datos la comparten WM_Central, API_Central y WM_Registry (los tres
contenedores montan el mismo volumen). Central escribe cada segundo el estado de las estaciones en
"estado_actual" y sus mensajes en "mensajes"; API_Central lo lee para el Front, y guarda
en "clima" lo que le manda WM_W. WM_Registry guarda las credenciales (tokens) de las
estaciones y Central las comprueba al autenticarlas.
Hay una copia de este fichero en WM_Central/, API_Central/ y WM_Registry/.

Al arrancar Central todas las estaciones están DESCONECTADA hasta que su monitor conecta
(el estado de "estado_actual" es solo una foto para la API, Central no lo lee al arrancar).

Cada función abre y cierra su propia conexión, porque Central usa varios hilos
y una conexión de sqlite3 solo se puede usar desde el hilo que la creó.
"""

import hashlib
import hmac
import os
import sqlite3
import time
from datetime import datetime

RUTA_BD = os.environ.get("WM_BD", "watermanagement.db")

# Operarios que se dan de alta la primera vez que se crea la base de datos
OPERARIOS_INICIALES = [
    ("FO-12", "Operario 12"),
    ("FO-15", "Operario 15"),
    ("FO-20", "Operario 20"),
]

# Estaciones que se dan de alta la primera vez (las demás, desde el menú de Central)
ESTACIONES_INICIALES = [
    ("WS-01", "River Park"),
    ("WS-02", "Parque Lo Morant"),
    ("WS-03", "Parque El Palmeral"),
    ("WS-04", "Parque Canalejas"),
]


MAX_MENSAJES = 200      # mensajes que se guardan (los más viejos se borran)
MAX_AUDITORIA = 5000    # eventos de auditoría que se guardan


def conectar():
    # timeout: si el otro proceso (Central o API_Central) está escribiendo, esperamos hasta 10 s
    return sqlite3.connect(RUTA_BD, timeout=10)


def ahora():
    return datetime.now().strftime("%Y-%m-%d %H:%M:%S")


def crear_tablas():
    """Crea las tablas si no existen y mete los operarios de ejemplo."""
    con = conectar()
    try:
        con.execute("""
            CREATE TABLE IF NOT EXISTS estaciones (
                id        TEXT PRIMARY KEY,
                ubicacion TEXT NOT NULL,
                bloqueada INTEGER NOT NULL DEFAULT 0
            )""")
        con.execute("""
            CREATE TABLE IF NOT EXISTS operarios (
                id     TEXT PRIMARY KEY,
                nombre TEXT NOT NULL
            )""")
        con.execute("""
            CREATE TABLE IF NOT EXISTS riegos (
                id         INTEGER PRIMARY KEY AUTOINCREMENT,
                estacion   TEXT NOT NULL,
                operario   TEXT NOT NULL,
                inicio     TEXT NOT NULL,
                duracion_s INTEGER,
                volumen_l  REAL,
                motivo     TEXT
            )""")
        con.execute("""
            CREATE TABLE IF NOT EXISTS clima (
                ws          TEXT PRIMARY KEY,
                ciudad      TEXT,
                temperatura REAL,
                descripcion TEXT,
                alerta      INTEGER NOT NULL DEFAULT 0,
                error       TEXT,
                actualizado TEXT
            )""")
        con.execute("""
            CREATE TABLE IF NOT EXISTS estado_actual (
                ws           TEXT PRIMARY KEY,
                ubicacion    TEXT,
                estado       TEXT,
                bloqueada    INTEGER,
                alerta_clima INTEGER,
                operario     TEXT,
                caudal       REAL,
                volumen      REAL,
                segundos     INTEGER,
                duracion     INTEGER,
                actualizado  TEXT
            )""")
        con.execute("""
            CREATE TABLE IF NOT EXISTS mensajes (
                id     INTEGER PRIMARY KEY AUTOINCREMENT,
                hora   TEXT NOT NULL,
                origen TEXT NOT NULL,
                texto  TEXT NOT NULL
            )""")
        con.execute("""
            CREATE TABLE IF NOT EXISTS credenciales (
                estacion   TEXT PRIMARY KEY,
                token_hash TEXT NOT NULL,
                caduca     REAL NOT NULL,
                creado     TEXT NOT NULL
            )""")
        con.execute("""
            CREATE TABLE IF NOT EXISTS claves (
                estacion TEXT PRIMARY KEY,
                clave    TEXT NOT NULL,
                creada   TEXT NOT NULL
            )""")
        con.execute("""
            CREATE TABLE IF NOT EXISTS auditoria (
                id          INTEGER PRIMARY KEY AUTOINCREMENT,
                fecha       TEXT NOT NULL,
                quien       TEXT NOT NULL,
                ip          TEXT,
                accion      TEXT NOT NULL,
                descripcion TEXT
            )""")
        # Columnas nuevas de la Release 2 en una tabla que ya existía (BD de la Release 1)
        _añadir_columna(con, "estado_actual", "revocada", "INTEGER DEFAULT 0")
        _añadir_columna(con, "estado_actual", "error_cifrado", "TEXT")
        # INSERT OR IGNORE: si el operario ya existe, no hace nada
        con.executemany("INSERT OR IGNORE INTO operarios (id, nombre) VALUES (?, ?)",
                        OPERARIOS_INICIALES)
        con.executemany("INSERT OR IGNORE INTO estaciones (id, ubicacion) VALUES (?, ?)",
                        ESTACIONES_INICIALES)
        con.commit()
    finally:
        con.close()


def _añadir_columna(con, tabla, columna, tipo):
    """Añade una columna si la tabla todavía no la tiene."""
    columnas = [fila[1] for fila in con.execute(f"PRAGMA table_info({tabla})")]
    if columna not in columnas:
        con.execute(f"ALTER TABLE {tabla} ADD COLUMN {columna} {tipo}")


# --------------------------------------------------------------- ESTACIONES

def cargar_estaciones():
    """Devuelve una lista de (id, ubicacion, bloqueada) con todas las estaciones."""
    con = conectar()
    try:
        filas = con.execute("SELECT id, ubicacion, bloqueada FROM estaciones").fetchall()
    finally:
        con.close()
    return [(id_ws, ubicacion, bool(bloqueada)) for id_ws, ubicacion, bloqueada in filas]


def guardar_estacion(id_estacion, ubicacion):
    """Da de alta una estación nueva, o actualiza su ubicación si ya existía."""
    con = conectar()
    try:
        con.execute("""
            INSERT INTO estaciones (id, ubicacion) VALUES (?, ?)
            ON CONFLICT(id) DO UPDATE SET ubicacion = excluded.ubicacion""",
                    (id_estacion, ubicacion))
        con.commit()
    finally:
        con.close()


def existe_estacion(id_estacion):
    con = conectar()
    try:
        fila = con.execute("SELECT 1 FROM estaciones WHERE id = ?", (id_estacion,)).fetchone()
    finally:
        con.close()
    return fila is not None


def borrar_estacion(id_estacion):
    """Baja de una estación: se borran la estación, su token y su clave."""
    con = conectar()
    try:
        con.execute("DELETE FROM estaciones WHERE id = ?", (id_estacion,))
        con.execute("DELETE FROM credenciales WHERE estacion = ?", (id_estacion,))
        con.execute("DELETE FROM claves WHERE estacion = ?", (id_estacion,))
        con.commit()
    finally:
        con.close()


def guardar_bloqueo(id_estacion, bloqueada):
    """Guarda si una estación está bloqueada (fuera de servicio) o no."""
    con = conectar()
    try:
        con.execute("UPDATE estaciones SET bloqueada = ? WHERE id = ?",
                    (1 if bloqueada else 0, id_estacion))
        con.commit()
    finally:
        con.close()


# ---------------------------------------------------------------- OPERARIOS

def existe_operario(id_operario):
    con = conectar()
    try:
        fila = con.execute("SELECT 1 FROM operarios WHERE id = ?", (id_operario,)).fetchone()
    finally:
        con.close()
    return fila is not None


def cargar_operarios():
    """Devuelve la lista de IDs de operarios dados de alta."""
    con = conectar()
    try:
        filas = con.execute("SELECT id FROM operarios ORDER BY id").fetchall()
    finally:
        con.close()
    return [fila[0] for fila in filas]


# ------------------------------------------------------------------- RIEGOS

def guardar_riego(estacion, operario, inicio, duracion_s, volumen_l, motivo):
    """Guarda un riego terminado en el historial."""
    con = conectar()
    try:
        con.execute("""
            INSERT INTO riegos (estacion, operario, inicio, duracion_s, volumen_l, motivo)
            VALUES (?, ?, ?, ?, ?, ?)""",
                    (estacion, operario, inicio, duracion_s, volumen_l, motivo))
        con.commit()
    finally:
        con.close()

def agua_por_estacion():
    """Devuelve {id_estacion: litros} con el agua total de los riegos terminados."""
    con = conectar()
    try:
        filas = con.execute("""
            SELECT estacion, COALESCE(SUM(volumen_l), 0) FROM riegos GROUP BY estacion""").fetchall()
    finally:
        con.close()
    return {estacion: litros for estacion, litros in filas}


def cargar_riegos(limite=20):
    """Últimos riegos terminados (los más recientes primero), como diccionarios."""
    con = conectar()
    try:
        filas = con.execute("""
            SELECT estacion, operario, inicio, duracion_s, volumen_l, motivo
            FROM riegos ORDER BY id DESC LIMIT ?""", (limite,)).fetchall()
    finally:
        con.close()
    return [{"ws": f[0], "operario": f[1], "inicio": f[2], "duracion": f[3],
             "volumen": f[4], "motivo": f[5]} for f in filas]


def cargar_operarios_detalle():
    """Operarios con su nombre y cuántos riegos han hecho."""
    con = conectar()
    try:
        filas = con.execute("""
            SELECT o.id, o.nombre, COUNT(r.id)
            FROM operarios o LEFT JOIN riegos r ON r.operario = o.id
            GROUP BY o.id ORDER BY o.id""").fetchall()
    finally:
        con.close()
    return [{"id": f[0], "nombre": f[1], "riegos": f[2]} for f in filas]


# -------------------------------------------------------- ESTADO EN DIRECTO

def guardar_estado_actual(lista):
    """Central guarda la foto del estado de todas las estaciones (cada segundo).
    lista = [{ws, ubicacion, estado, bloqueada, alerta_clima, operario, caudal, volumen,
              segundos, duracion}, ...]"""
    hora = ahora()
    con = conectar()
    try:
        con.execute("DELETE FROM estado_actual")
        con.executemany("""
            INSERT INTO estado_actual (ws, ubicacion, estado, bloqueada, alerta_clima, operario,
                                       caudal, volumen, segundos, duracion, actualizado,
                                       revocada, error_cifrado)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                        [(e["ws"], e["ubicacion"], e["estado"], int(e["bloqueada"]),
                          int(e["alerta_clima"]), e["operario"], e["caudal"], e["volumen"],
                          e["segundos"], e["duracion"], hora, int(e.get("revocada", False)),
                          e.get("error_cifrado")) for e in lista])
        con.commit()
    finally:
        con.close()


def cargar_estado_actual():
    """La última foto que guardó Central (la usa API_Central)."""
    con = conectar()
    try:
        con.row_factory = sqlite3.Row
        filas = con.execute("SELECT * FROM estado_actual ORDER BY ws").fetchall()
    finally:
        con.close()
    return [dict(f) for f in filas]


# -------------------------------------------------------------------- CLIMA

def guardar_clima(ws, ciudad, temperatura, descripcion, alerta, error):
    """Guarda (o actualiza) lo último que sabemos del clima de una estación."""
    con = conectar()
    try:
        con.execute("""
            INSERT INTO clima (ws, ciudad, temperatura, descripcion, alerta, error, actualizado)
            VALUES (?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(ws) DO UPDATE SET ciudad = excluded.ciudad,
                temperatura = excluded.temperatura, descripcion = excluded.descripcion,
                alerta = excluded.alerta, error = excluded.error,
                actualizado = excluded.actualizado""",
                    (ws, ciudad, temperatura, descripcion, int(alerta), error, ahora()))
        con.commit()
    finally:
        con.close()


def cargar_clima():
    """Clima de todas las estaciones, como diccionarios."""
    con = conectar()
    try:
        con.row_factory = sqlite3.Row
        filas = con.execute("SELECT * FROM clima ORDER BY ws").fetchall()
    finally:
        con.close()
    return [dict(f, alerta=bool(f["alerta"])) for f in filas]


def cargar_clima_ws(ws):
    """Clima de una estación, o None si WM_W todavía no ha mandado nada."""
    for fila in cargar_clima():
        if fila["ws"] == ws:
            return fila
    return None


def borrar_clima(ws):
    con = conectar()
    try:
        con.execute("DELETE FROM clima WHERE ws = ?", (ws,))
        con.commit()
    finally:
        con.close()


def cargar_alertas_clima():
    """Conjunto de estaciones que están ahora mismo en alerta por el clima."""
    return {fila["ws"] for fila in cargar_clima() if fila["alerta"]}


# ----------------------------------------------------------------- MENSAJES

def guardar_mensaje(origen, texto):
    """Guarda un mensaje para el Front (y borra los más viejos)."""
    con = conectar()
    try:
        con.execute("INSERT INTO mensajes (hora, origen, texto) VALUES (?, ?, ?)",
                    (ahora(), origen, texto))
        con.execute("DELETE FROM mensajes WHERE id <= (SELECT MAX(id) FROM mensajes) - ?",
                    (MAX_MENSAJES,))
        con.commit()
    finally:
        con.close()


def cargar_mensajes(limite=50):
    """Últimos mensajes (los más recientes primero)."""
    con = conectar()
    try:
        filas = con.execute("SELECT hora, origen, texto FROM mensajes ORDER BY id DESC LIMIT ?",
                            (limite,)).fetchall()
    finally:
        con.close()
    return [{"hora": f[0], "origen": f[1], "texto": f[2]} for f in filas]


# ------------------------------------------------ CREDENCIALES (WM_Registry)
# Del token solo se guarda su resumen SHA-256: aunque alguien lea la base de datos,
# no puede sacar el token para hacerse pasar por la estación.

def resumen(token):
    return hashlib.sha256(token.encode()).hexdigest()


def guardar_credencial(estacion, token, caduca):
    """WM_Registry guarda el token nuevo de una estación (sustituye al anterior)."""
    con = conectar()
    try:
        con.execute("""
            INSERT INTO credenciales (estacion, token_hash, caduca, creado) VALUES (?, ?, ?, ?)
            ON CONFLICT(estacion) DO UPDATE SET token_hash = excluded.token_hash,
                caduca = excluded.caduca, creado = excluded.creado""",
                    (estacion, resumen(token), caduca, ahora()))
        con.commit()
    finally:
        con.close()


def comprobar_token(estacion, token):
    """Central comprueba el token de una estación. Devuelve (correcto, motivo)."""
    con = conectar()
    try:
        fila = con.execute("SELECT token_hash, caduca FROM credenciales WHERE estacion = ?",
                           (estacion,)).fetchone()
    finally:
        con.close()
    if fila is None:
        return False, "no esta registrada en WM_Registry"
    if not token or not hmac.compare_digest(fila[0], resumen(token)):
        return False, "token incorrecto"
    if fila[1] < time.time():
        return False, "el token ha caducado (hay que registrarse de nuevo en WM_Registry)"
    return True, "token correcto"


def cargar_credenciales():
    """{estacion: {caduca, creado, huella}} - nunca el token. La huella son los 8 primeros
    caracteres del resumen, para que en el Front se vea si el token ha cambiado."""
    con = conectar()
    try:
        filas = con.execute("SELECT estacion, token_hash, caduca, creado FROM credenciales").fetchall()
    finally:
        con.close()
    return {f[0]: {"caduca": datetime.fromtimestamp(f[2]).strftime("%Y-%m-%d %H:%M:%S"),
                   "caducado": f[2] < time.time(), "creado": f[3], "huella": f[1][:8]}
            for f in filas}


# ------------------------------------------------------ CLAVES (WM_Central)

def guardar_clave(estacion, clave):
    con = conectar()
    try:
        con.execute("""
            INSERT INTO claves (estacion, clave, creada) VALUES (?, ?, ?)
            ON CONFLICT(estacion) DO UPDATE SET clave = excluded.clave, creada = excluded.creada""",
                    (estacion, clave, ahora()))
        con.commit()
    finally:
        con.close()


def borrar_clave(estacion):
    con = conectar()
    try:
        con.execute("DELETE FROM claves WHERE estacion = ?", (estacion,))
        con.commit()
    finally:
        con.close()


def cargar_claves():
    """{estacion: clave}. Solo lo usa WM_Central."""
    con = conectar()
    try:
        filas = con.execute("SELECT estacion, clave FROM claves").fetchall()
    finally:
        con.close()
    return dict(filas)


def estaciones_con_clave():
    """{estacion: fecha de la clave} (sin la clave), para la API."""
    con = conectar()
    try:
        filas = con.execute("SELECT estacion, creada FROM claves").fetchall()
    finally:
        con.close()
    return dict(filas)


# ---------------------------------------------------------------- AUDITORÍA

def guardar_auditoria(quien, ip, accion, descripcion):
    """Un evento de auditoría: fecha y hora, quién, desde dónde, qué acción y detalles."""
    con = conectar()
    try:
        con.execute("""
            INSERT INTO auditoria (fecha, quien, ip, accion, descripcion)
            VALUES (?, ?, ?, ?, ?)""", (ahora(), quien, ip, accion, descripcion))
        con.execute("DELETE FROM auditoria WHERE id <= (SELECT MAX(id) FROM auditoria) - ?",
                    (MAX_AUDITORIA,))
        con.commit()
    finally:
        con.close()


def cargar_auditoria(limite=50):
    """Últimos eventos de auditoría (los más recientes primero)."""
    con = conectar()
    try:
        filas = con.execute("""
            SELECT fecha, quien, ip, accion, descripcion FROM auditoria
            ORDER BY id DESC LIMIT ?""", (limite,)).fetchall()
    finally:
        con.close()
    return [{"fecha": f[0], "quien": f[1], "ip": f[2], "accion": f[3], "descripcion": f[4]}
            for f in filas]
