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

Release 2: la base de datos la comparten WM_Central y API_Central (los dos contenedores
montan el mismo volumen). Central escribe cada segundo el estado de las estaciones en
"estado_actual" y sus mensajes en "mensajes"; API_Central lo lee para el Front, y guarda
en "clima" lo que le manda WM_W. Hay una copia de este fichero en WM_Central/ y API_Central/.

Al arrancar Central todas las estaciones están DESCONECTADA hasta que su monitor conecta
(el estado de "estado_actual" es solo una foto para la API, Central no lo lee al arrancar).

Cada función abre y cierra su propia conexión, porque Central usa varios hilos
y una conexión de sqlite3 solo se puede usar desde el hilo que la creó.
"""

import os
import sqlite3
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
        # INSERT OR IGNORE: si el operario ya existe, no hace nada
        con.executemany("INSERT OR IGNORE INTO operarios (id, nombre) VALUES (?, ?)",
                        OPERARIOS_INICIALES)
        con.executemany("INSERT OR IGNORE INTO estaciones (id, ubicacion) VALUES (?, ?)",
                        ESTACIONES_INICIALES)
        con.commit()
    finally:
        con.close()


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
                                       caudal, volumen, segundos, duracion, actualizado)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                        [(e["ws"], e["ubicacion"], e["estado"], int(e["bloqueada"]),
                          int(e["alerta_clima"]), e["operario"], e["caudal"], e["volumen"],
                          e["segundos"], e["duracion"], hora) for e in lista])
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
