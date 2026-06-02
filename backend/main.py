import asyncio
import json
import logging
from contextlib import asynccontextmanager

from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
from kafka import KafkaConsumer

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

KAFKA_BROKER = "localhost:9092"
AGG_TOPIC = "aggregated_trades"

# Global list of active websocket connections
active_connections = []

async def consume_kafka():
    # kafka-python consumer is blocking, we should run it in a thread, 
    # but for this simple demo, we can use a small timeout and asyncio.sleep
    consumer = KafkaConsumer(
        AGG_TOPIC,
        bootstrap_servers=[KAFKA_BROKER],
        auto_offset_reset='latest',
        group_id='fastapi-ws-group',
        value_deserializer=lambda x: json.loads(x.decode('utf-8')),
        consumer_timeout_ms=100
    )
    logger.info(f"Subscribed to topic: {AGG_TOPIC}")

    try:
        while True:
            # We use a short consumer_timeout_ms so it yields often
            messages = consumer.poll(timeout_ms=100)
            if not messages:
                await asyncio.sleep(0.1)
                continue
            
            for tp, msgs in messages.items():
                for msg in msgs:
                    data = msg.value
                    
                    # Broadcast to all connected clients
                    disconnected = []
                    for connection in active_connections:
                        try:
                            await connection.send_text(json.dumps(data))
                        except Exception as e:
                            logger.error(f"Error sending message: {e}")
                            disconnected.append(connection)
                    
                    for conn in disconnected:
                        if conn in active_connections:
                            active_connections.remove(conn)

    except Exception as e:
        logger.error(f"Kafka consumer error: {e}")
    finally:
        consumer.close()

@asynccontextmanager
async def lifespan(app: FastAPI):
    # Start Kafka consumer in background
    task = asyncio.create_task(consume_kafka())
    yield
    # Shutdown
    task.cancel()
    try:
        await task
    except asyncio.CancelledError:
        pass

app = FastAPI(lifespan=lifespan)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

@app.websocket("/ws")
async def websocket_endpoint(websocket: WebSocket):
    await websocket.accept()
    active_connections.append(websocket)
    logger.info("New WebSocket connection accepted")
    try:
        while True:
            # Just keep the connection open, we only push data
            await websocket.receive_text()
    except WebSocketDisconnect:
        logger.info("WebSocket disconnected")
        if websocket in active_connections:
            active_connections.remove(websocket)

@app.get("/")
async def root():
    return {"message": "Kafka WebSocket Backend is running"}
