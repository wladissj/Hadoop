import json
import os
import sys
import time

import requests
from kafka import KafkaProducer

GITHUB_USER = "wladissj"
TOPIC = "bicing_abastecimiento_" + GITHUB_USER
BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
API_URL = "https://api.citybik.es/gbfs/2/bicing/station_status.json"
INTERVALO_SEG = int(os.getenv("INTERVALO_SEG", "30"))
CONSULTAS = int(os.getenv("CONSULTAS", "5"))


def obtener_estaciones():
    r = requests.get(API_URL, timeout=30)
    r.raise_for_status()
    return r.json()["data"]["stations"]


def main():
    producer = KafkaProducer(
        bootstrap_servers=BOOTSTRAP,
        key_serializer=lambda k: k.encode("utf-8"),
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        acks="all",
    )
    for i in range(1, CONSULTAS + 1):
        try:
            estaciones = obtener_estaciones()
        except Exception as e:
            print("[consulta %d] error API: %s" % (i, e), file=sys.stderr)
            time.sleep(INTERVALO_SEG)
            continue
        futuros = []
        for est in estaciones:
            sid = str(est.get("station_id"))
            msg = {
                "station_id": sid,
                "num_bikes_available": est.get("num_bikes_available"),
                "num_docks_available": est.get("num_docks_available"),
                "last_reported": est.get("last_reported"),
            }
            futuros.append((sid, producer.send(TOPIC, key=sid, value=msg)))
        producer.flush()
        for sid, f in futuros:
            md = f.get(timeout=30)
            print("[consulta %d] key=%s -> topic=%s partition=%d offset=%d" % (i, sid, md.topic, md.partition, md.offset))
        print("[consulta %d] %d mensajes publicados (%s)" % (i, len(futuros), time.strftime("%Y-%m-%d %H:%M:%S")))
        if i < CONSULTAS:
            time.sleep(INTERVALO_SEG)
    producer.close()


if __name__ == "__main__":
    main()
