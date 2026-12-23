"""Ingestor de PRUEBAS: MQTT del RAK WisGate -> tabla uplinks (calidad de aire).

Trama de 12 bytes, big-endian (igual que el decoder del gateway):
  0-1 temperatura int16 /100 °C | 2-3 humedad /100 %HR | 4-5 presión /10 hPa
  6-7 PM1.0 | 8-9 PM2.5 | 10-11 PM10  (µg/m³)  0xFFFF = sin dato -> NULL
Todos los valores son promedios calculados en el nodo.
"""
import base64
import json
import logging
import os
import time

import paho.mqtt.client as mqtt
import psycopg

log = logging.getLogger("calidad")
DSN = os.environ["DSN"]


def decodificar(b: bytes) -> dict:
    if len(b) != 12:
        raise ValueError(f"se esperaban 12 bytes, llegaron {len(b)}")
    u = lambda i: (b[i] << 8) | b[i + 1]
    s = lambda i: u(i) - 0x10000 if u(i) > 0x7FFF else u(i)
    pm = lambda i: None if u(i) == 0xFFFF else u(i)   # 0xFFFF = sin dato del sensor PM
    return {"temperatura": s(0) / 100, "humedad": u(2) / 100, "presion": u(4) / 10,
            "pm1_0": pm(6), "pm2_5": pm(8), "pm10": pm(10)}


class Base:
    def __init__(self):
        self.conn = None

    def insertar(self, fila: dict) -> None:
        for intento in range(3):
            try:
                if self.conn is None or self.conn.closed:
                    self.conn = psycopg.connect(DSN, autocommit=True)
                cols = ", ".join(fila)
                vals = ", ".join(f"%({k})s" for k in fila)
                self.conn.execute(f"INSERT INTO uplinks ({cols}) VALUES ({vals})", fila)
                return
            except psycopg.OperationalError as e:
                log.error("Base no disponible (%s), reintento…", e)
                self.conn = None
                time.sleep(2 * (intento + 1))
        log.error("Uplink perdido: no se pudo escribir en la base")


def on_connect(client, ud, flags, rc, props=None):
    if rc.is_failure:
        log.error("Broker rechazó la conexión: %s", rc)
        return
    client.subscribe(ud["topic"], qos=0)
    log.info("Conectado y suscrito a %s", ud["topic"])


def on_message(client, ud, msg):
    try:
        m = json.loads(msg.payload)
        data = m.get("data") or ""
        b = (bytes.fromhex(data) if "hex" in str(m.get("data_encode", "")).lower()
             else base64.b64decode(data))
        rx = (m.get("rxInfo") or [{}])[0]
        tx = m.get("txInfo") or {}
        fila = {"device_id": msg.topic.split("/")[3], "f_cnt": m.get("fCnt", 0),
                "f_port": m.get("fPort"), "payload_hex": b.hex(),
                "rssi": rx.get("rssi"), "snr": rx.get("loRaSNR", rx.get("snr")),
                "dr": tx.get("dr"), "frecuencia": tx.get("frequency")}
    except Exception as e:
        log.error("Mensaje ilegible, se descarta: %s", e)
        return
    try:
        fila.update(decodificar(b))
    except ValueError as e:
        fila["error"] = str(e)
    ud["bd"].insertar(fila)
    log.info("f_cnt=%s %s %s", fila["f_cnt"], fila["payload_hex"],
             fila.get("error") or f"T={fila['temperatura']} PM2.5={fila['pm2_5']}")


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    ud = {"bd": Base(), "topic": os.environ["MQTT_TOPIC"]}
    c = mqtt.Client(callback_api_version=mqtt.CallbackAPIVersion.VERSION2,
                    client_id=os.environ.get("MQTT_CLIENT_ID", "calidadaire-pruebas"),
                    userdata=ud)
    if os.environ.get("MQTT_USER"):
        c.username_pw_set(os.environ["MQTT_USER"], os.environ.get("MQTT_PASS"))
    c.on_connect = on_connect
    c.on_message = on_message
    c.reconnect_delay_set(1, 60)
    c.connect(os.environ["MQTT_HOST"], int(os.environ.get("MQTT_PORT", 1883)), keepalive=60)
    c.loop_forever(retry_first_connection=True)


if __name__ == "__main__":
    main()
