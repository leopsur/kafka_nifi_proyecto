import json
import random
import time
from datetime import datetime, timezone
from faker import Faker
from kafka import KafkaProducer

fake = Faker("es_ES")

producer = KafkaProducer(
    bootstrap_servers=["localhost:9092"],
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    key_serializer=lambda k: k.encode("utf-8") if k else None,
)

CHANNELS = ["ONLINE", "SALA"]
STATIONS = ["GRILL", "FRY", "COLD_BAR", "OVEN"]
METHODS = ["CARD", "APPLE_PAY", "CASH"]


def now_iso():
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def run_simulation():
    order_seq = 10000
    print("Iniciando simulación de eventos GastroFlow hacia Kafka (Ctrl+C para detener)...")

    while True:
        order_seq += 1
        order_id = f"ORD-{order_seq}"
        channel = random.choice(CHANNELS)
        # 1 de cada 8 pedidos tendrá subtotal 0 para probar el filtrado de calidad en NiFi
        subtotal = 0.0 if random.randint(1, 8) == 1 else round(random.uniform(12.5, 85.0), 2)

        order_event = {
            "order_id": order_id,
            "customer_email": fake.email(),
            "channel": channel,
            "table_number": random.randint(1, 25) if channel == "SALA" else 0,
            "items_count": random.randint(1, 6),
            "subtotal": subtotal,
            "event_timestamp": now_iso(),
        }
        producer.send("orders-created", key=order_id, value=order_event)
        print(f"[orders-created] {order_id} | Canal: {channel} | Subtotal: {subtotal}€")

        if subtotal > 0:
            kitchen_event = {
                "event_id": f"EVT-{random.randint(10000, 99999)}",
                "order_id": order_id,
                "station": random.choice(STATIONS),
                "status": random.choice(["RECEIVED", "PREPARING", "READY"]),
                "prep_time_sec": random.randint(180, 900),
                "event_timestamp": now_iso(),
            }
            producer.send("kitchen-status", key=order_id, value=kitchen_event)

            payment_event = {
                "payment_id": f"PAY-{random.randint(10000, 99999)}",
                "order_id": order_id,
                "payment_method": random.choice(METHODS),
                "amount": subtotal,
                "tip": round(subtotal * random.choice([0.0, 0.05, 0.10]), 2),
                "status": "APPROVED",
                "event_timestamp": now_iso(),
            }
            producer.send("payments-processed", key=order_id, value=payment_event)

        producer.flush()
        time.sleep(2)


if __name__ == "__main__":
    try:
        run_simulation()
    except KeyboardInterrupt:
        print("\nSimulación detenida correctamente.")
        producer.close()
