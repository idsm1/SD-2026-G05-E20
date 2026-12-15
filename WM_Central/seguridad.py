"""
seguridad.py - Cifrado simétrico y certificados TLS (Release 2).

Hay una copia de este fichero en WM_Central/, WM_WS/ y WM_Registry/ (cada carpeta se
construye sola con Docker). Si se cambia, hay que cambiarlo en todas las copias.

1. CIFRADO SIMÉTRICO de los mensajes entre WM_Central y las estaciones (Kafka).
   Usamos Fernet, de la librería "cryptography":
     - AES-128 en modo CBC para cifrar  +  HMAC-SHA256 para firmar.
     - Si alguien cambia un solo bit del mensaje, o se usa otra clave, el HMAC no
       coincide y el mensaje se rechaza (no se descifra "basura").
     - Cada mensaje lleva un vector de inicialización aleatorio y la hora: el mismo
       mensaje cifrado dos veces da textos distintos.
     - La clave es de 32 bytes en base64 (texto), fácil de enviar en una trama.
   Cada estación tiene SU clave, que genera WM_Central al autenticarla.

2. CERTIFICADOS AUTOFIRMADOS para los canales TLS:
     - WM_Registry sirve su API por HTTPS.
     - El socket entre WM_WS_M (monitor) y WM_Central va cifrado con TLS: así el token
       y la clave simétrica nunca viajan en claro.
   Si el certificado no existe, se crea la primera vez (RSA 2048, válido 1 año).
"""

import datetime
import json
import os
import ssl

from cryptography import x509
from cryptography.fernet import Fernet, InvalidToken
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from cryptography.x509.oid import NameOID


# ------------------------------------------------------- CIFRADO SIMÉTRICO

class MensajeIlegible(Exception):
    """El mensaje no se puede descifrar: la clave no es la buena o lo han modificado."""


def nueva_clave():
    """Genera una clave simétrica nueva (texto en base64)."""
    return Fernet.generate_key().decode()


def cifrar(clave, mensaje):
    """Cifra un diccionario. Devuelve texto (base64) que se puede meter en un JSON."""
    return Fernet(clave.encode()).encrypt(json.dumps(mensaje).encode()).decode()


def descifrar(clave, texto):
    """Descifra lo que devolvió cifrar(). Si no se puede, lanza MensajeIlegible."""
    try:
        return json.loads(Fernet(clave.encode()).decrypt(texto.encode()))
    except (InvalidToken, ValueError, TypeError, AttributeError) as e:
        raise MensajeIlegible("Mensaje no comprensible (clave incorrecta o mensaje alterado)") from e


# ------------------------------------------------------------- CERTIFICADOS

def certificado(carpeta, nombre):
    """Devuelve (ruta_certificado, ruta_clave_privada). Si no existen, los crea."""
    os.makedirs(carpeta, exist_ok=True)
    ruta_cert = os.path.join(carpeta, f"{nombre}_cert.pem")
    ruta_clave = os.path.join(carpeta, f"{nombre}_clave.pem")
    if os.path.exists(ruta_cert) and os.path.exists(ruta_clave):
        return ruta_cert, ruta_clave

    clave = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    sujeto = x509.Name([x509.NameAttribute(NameOID.ORGANIZATION_NAME, "WaterManagement SD"),
                        x509.NameAttribute(NameOID.COMMON_NAME, nombre)])
    ahora = datetime.datetime.now(datetime.timezone.utc)
    cert = (x509.CertificateBuilder()
            .subject_name(sujeto).issuer_name(sujeto)          # autofirmado: él mismo
            .public_key(clave.public_key())
            .serial_number(x509.random_serial_number())
            .not_valid_before(ahora - datetime.timedelta(minutes=5))
            .not_valid_after(ahora + datetime.timedelta(days=365))
            .sign(clave, hashes.SHA256()))

    with open(ruta_clave, "wb") as f:
        f.write(clave.private_bytes(serialization.Encoding.PEM,
                                    serialization.PrivateFormat.TraditionalOpenSSL,
                                    serialization.NoEncryption()))
    os.chmod(ruta_clave, 0o600)
    with open(ruta_cert, "wb") as f:
        f.write(cert.public_bytes(serialization.Encoding.PEM))
    return ruta_cert, ruta_clave


def contexto_servidor(carpeta, nombre):
    """Contexto TLS para un servidor (WM_Central, WM_Registry)."""
    ruta_cert, ruta_clave = certificado(carpeta, nombre)
    ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    ctx.minimum_version = ssl.TLSVersion.TLSv1_2
    ctx.load_cert_chain(ruta_cert, ruta_clave)
    return ctx


def contexto_cliente():
    """Contexto TLS para un cliente (el monitor).
    El canal va cifrado. Como los certificados son autofirmados, no se comprueba quién
    los firmó (no hay una autoridad de certificación). Está explicado en la memoria."""
    ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
    ctx.minimum_version = ssl.TLSVersion.TLSv1_2
    ctx.check_hostname = False
    ctx.verify_mode = ssl.CERT_NONE
    return ctx
