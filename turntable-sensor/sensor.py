import asyncio
import json
import random
import time
import websockets

BRIDGE_URL = "ws://localhost:8080/ws/sensor"
SENSOR_ID = "turntable-001"
STANDARD_RPM = 33.3
REPORT_INTERVAL = 1.0


async def generate_rpm():
    base = STANDARD_RPM
    drift = random.uniform(-0.15, 0.15)
    noise = random.gauss(0, 0.02)
    rpm = base + drift + noise
    return round(rpm, 3)


async def send_rpm_data():
    while True:
        try:
            async with websockets.connect(BRIDGE_URL, ping_interval=20) as ws:
                print(f"[sensor] Connected to bridge at {BRIDGE_URL}")
                while True:
                    rpm = await generate_rpm()
                    payload = {
                        "type": "rpm",
                        "sensor_id": SENSOR_ID,
                        "timestamp": time.time(),
                        "rpm": rpm,
                        "standard_rpm": STANDARD_RPM,
                        "deviation": round(rpm - STANDARD_RPM, 3)
                    }
                    await ws.send(json.dumps(payload))
                    print(f"[sensor] sent: rpm={rpm:.3f}  dev={payload['deviation']:+.3f}")
                    await asyncio.sleep(REPORT_INTERVAL)
        except websockets.exceptions.ConnectionClosed:
            print("[sensor] Connection closed, reconnecting in 2s...")
            await asyncio.sleep(2)
        except Exception as e:
            print(f"[sensor] Error: {e}, reconnecting in 2s...")
            await asyncio.sleep(2)


if __name__ == "__main__":
    asyncio.run(send_rpm_data())
