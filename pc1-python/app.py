"""
PC1 (Python)
------------
- PRODUCE el mensaje inicial (con timestamp de envío) hacia el broker de PC2.
- CONSUME de SU PROPIO broker el mensaje que PC3 le devuelve.
- Al recibirlo, calcula la diferencia entre el timestamp de envío y el actual
  (el "round-trip": cuánto tardó en dar la vuelta completa al anillo).

El topic se crea solo en el broker (KAFKA_AUTO_CREATE_TOPICS_ENABLE=true),
por eso NO usamos KafkaAdminClient (da NodeNotReadyError con brokers KRaft).

Anillo:  PC1 -> PC2 -> PC3 -> PC1
"""
import os
import json
import time
import uuid
import threading

from kafka import KafkaProducer, KafkaConsumer
from dotenv import load_dotenv

load_dotenv()

MY_IP = os.getenv("MY_IP", "localhost")            # IP real de ESTA computadora (PC1)
NEXT_BROKER = os.getenv("NEXT_BROKER", "localhost:9092")  # broker de PC2
SELF_BROKER = f"{MY_IP}:9092"                       # mi propio broker (aquí me regresa PC3)
TOPIC = "phone-message"


def esperar_regreso():
    """Escucha en mi propio broker el mensaje que PC3 me devuelve."""
    consumer = KafkaConsumer(
        TOPIC,
        bootstrap_servers=SELF_BROKER,
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
        auto_offset_reset="latest",
        group_id="pc1",
    )
    print(f"[PC1] Escuchando el regreso en {SELF_BROKER} (topic '{TOPIC}')...")
    for msg in consumer:
        d = msg.value
        enviado = d["timestamp"]          # ms en que PC1 lo envió originalmente
        ahora = time.time() * 1000         # ms actuales
        diff = ahora - enviado             # diferencia (round-trip)
        print("-" * 55)
        print(f"[PC1] Regresó el mensaje {d['id']}")
        print(f"      Timestamp enviado : {enviado:.0f} ms")
        print(f"      Timestamp actual  : {ahora:.0f} ms")
        print(f"      Diferencia        : {diff:.0f} ms  ({diff/1000:.3f} s)")
        print("-" * 55)


def enviar():
    """Envía un mensaje nuevo a PC2 cada 5 segundos."""
    producer = KafkaProducer(
        bootstrap_servers=NEXT_BROKER,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )
    while True:
        msg = {"id": uuid.uuid4().hex[:8], "timestamp": time.time() * 1000}
        producer.send(TOPIC, msg)
        producer.flush()
        print(f"[PC1] -> Enviado {msg['id']} a PC2 ({NEXT_BROKER})  ts={msg['timestamp']:.0f}")
        time.sleep(5)


if __name__ == "__main__":
    # El consumidor corre en un hilo aparte para no bloquear el envío.
    threading.Thread(target=esperar_regreso, daemon=True).start()
    enviar()
