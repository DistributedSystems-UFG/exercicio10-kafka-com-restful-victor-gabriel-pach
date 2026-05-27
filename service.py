import json, threading
from flask import Flask, jsonify, request
from kafka import KafkaConsumer
from datetime import datetime
from collections import deque
from const import KAFKA_HOST, SERVICE_PORT

app = Flask(__name__)
history = deque(maxlen=100)
latest = None
lock = threading.Lock()

def kafka_consumer_thread():
    global latest
    consumer = KafkaConsumer(
        "temperature-avg",
        bootstrap_servers=f"{KAFKA_HOST}:9092",
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
        auto_offset_reset="earliest",
        group_id="service-rest-group"
    )
    print("Service consuming 'temperature-avg'...")
    for msg in consumer:
        data = msg.value
        with lock:
            history.append(data)
            latest = data
        print(f"Stored: {data}")

@app.route("/latest", methods=["GET"])
def get_latest():
    with lock:
        if latest is None:
            return jsonify({"average": None, "timestamp": "no data yet"})
        return jsonify(latest)

@app.route("/history", methods=["GET"])
def get_history():
    with lock:
        return jsonify(list(history))

@app.route("/range", methods=["GET"])
def get_range():
    start = request.args.get("start")
    end = request.args.get("end")
    with lock:
        filtered = [r for r in history if start <= r["timestamp"] <= end]
    if not filtered:
        return jsonify({"average": None, "timestamp": "no data in range"})
    avg = round(sum(r["average"] for r in filtered) / len(filtered), 2)
    return jsonify({"average": avg, "timestamp": datetime.utcnow().isoformat()})

if __name__ == "__main__":
    t = threading.Thread(target=kafka_consumer_thread, daemon=True)
    t.start()
    print(f"REST Service running on port {SERVICE_PORT}...")
    app.run(host="0.0.0.0", port=int(SERVICE_PORT))