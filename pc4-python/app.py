"""
PC4 (Python)
------------
- CONSUME de SU PROPIO broker el mensaje que PC3 le envió.
- DEVUELVE el mismo mensaje (conservando el timestamp original) al broker de PC1,
  que es quien calculará la diferencia de tiempo.

Anillo:  PC1 -> PC2 -> PC3 -> PC4 -> PC1
"""
import os
import json

from kafka import KafkaProducer, KafkaConsumer
from dotenv import load_dotenv

load_dotenv()

MY_IP       = os.getenv("MY_IP", "localhost")           # IP real de ESTA computadora (PC4)
NEXT_BROKER = os.getenv("NEXT_BROKER", "localhost:9092") # broker de PC1
SELF_BROKER = f"{MY_IP}:9092"                            # mi propio broker (aquí escribe PC3)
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
    group_id="pc4",
)

print(f"[PC4] Escuchando {SELF_BROKER} (topic '{TOPIC}')...")
for msg in consumer:
    d = msg.value
    print(f"[PC4] Recibido {d['id']} de PC3. Devolviendo a PC1 ({NEXT_BROKER})")
    producer.send(TOPIC, d)
    producer.flush()
