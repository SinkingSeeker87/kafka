"""
PC2 (Python)
------------
- CONSUME de SU PROPIO broker el mensaje que PC1 le envió.
- REENVÍA el mismo mensaje (conservando el timestamp original) al broker de PC3.

Anillo:  PC1 -> PC2 -> PC3 -> PC4 -> PC1
"""
import os
import json

from kafka import KafkaProducer, KafkaConsumer
from dotenv import load_dotenv

load_dotenv()

MY_IP       = os.getenv("MY_IP", "localhost")           # IP real de ESTA computadora (PC2)
NEXT_BROKER = os.getenv("NEXT_BROKER", "localhost:9092") # broker de PC3
SELF_BROKER = f"{MY_IP}:9092"                            # mi propio broker (aquí escribe PC1)
TOPIC = "phone-message"

producer = KafkaProducer(
    bootstrap_servers=NEXT_BROKER,
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
)

consumer = KafkaConsumer(
    TOPIC,
    bootstrap_servers=SELF_BROKER,
    value_deserializer=lambda v: json.loads(v.decode("utf-8")),
    auto_offset_reset="latest",
    group_id="pc2",
)

print(f"[PC2] Escuchando {SELF_BROKER} (topic '{TOPIC}')...")
for msg in consumer:
    d = msg.value
    print(f"[PC2] Recibido {d['id']} de PC1. Reenviando a PC3 ({NEXT_BROKER})")
    producer.send(TOPIC, d)
    producer.flush()
