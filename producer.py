import json
import websocket
from kafka import KafkaProducer

KAFKA_TOPIC = "raw_trades"

producer = KafkaProducer(
    bootstrap_servers=['localhost:9092'],
    value_serializer=lambda x: json.dumps(x).encode('utf-8')
)

def on_message(ws, message):
    data = json.loads(message)
    trade = {
        "symbol": data.get("s"),
        "price": float(data.get("p", 0)),
        "quantity": float(data.get("q", 0)),
        "timestamp": data.get("E")
    }
    producer.send(KAFKA_TOPIC, value=trade)
    print(f"Produced: {trade}")

def on_error(ws, error):
    print(f"[Error] WebSocket Error: {error}")

def on_close(ws, close_status_code, close_msg):
    print("[Closed] WebSocket Closed")

def on_open(ws):
    print("[Connected] Connected to Binance WebSocket")

if __name__ == "__main__":
    url = "wss://stream.binance.com:9443/ws/btcusdt@trade"
    ws = websocket.WebSocketApp(
        url,
        on_open=on_open,
        on_message=on_message,
        on_error=on_error,
        on_close=on_close
    )
    try:
        ws.run_forever()
    except KeyboardInterrupt:
        pass
    finally:
        producer.flush()
        producer.close()
