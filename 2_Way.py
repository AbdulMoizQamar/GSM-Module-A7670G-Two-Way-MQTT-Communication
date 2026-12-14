import serial
import time
import json
import threading
import queue
import re
from datetime import datetime, timezone

# ============================================================
# CONFIGURATION
# ============================================================

SERIAL_PORT = "/dev/ttyS3"
BAUD_RATE = 115200

APN = "ufone.pinternet"

MQTT_BROKER = "broker.emqx.io"
MQTT_PORT = 1883
CLIENT_ID = "18200_SIM1"

CLIENT_INDEX = 0
MQTT_QOS = 0

PUBLISH_TOPIC = "18200"
SUBSCRIBE_TOPIC = "price"

PUBLISH_INTERVAL = 10          # seconds between publishes

MAX_PUBLISH_FAILURES = 3       # reconnect after this many failures in a row
RECONNECT_DELAY = 10           # seconds to wait after a failed reconnect

# ============================================================
# SERIAL
# ============================================================

ser = serial.Serial(
    SERIAL_PORT,
    BAUD_RATE,
    timeout=0.1,
    write_timeout=5,
    rtscts=False,
    dsrdtr=False
)

response_queue = queue.Queue()
reader_running = True
mqtt_started = False

# Set by the reader thread
connection_lost = threading.Event()   # modem reported MQTT/network loss
reader_failed = threading.Event()     # serial port itself failed

rx_lock = threading.Lock()
rx_mode = None
rx_remaining = 0
rx_topic = bytearray()
rx_payload = bytearray()
rx_expected_topic = 0
rx_expected_payload = 0


# ============================================================
# MODEM SERIAL READER
# ============================================================

def serial_reader():
    global rx_mode
    global rx_remaining
    global rx_topic
    global rx_payload
    global rx_expected_topic
    global rx_expected_payload

    line_buffer = bytearray()

    while reader_running:
        try:
            with rx_lock:
                mode = rx_mode
                remaining = rx_remaining

            if mode in ("topic", "payload") and remaining > 0:
                data = ser.read(remaining)

                if not data:
                    continue

                with rx_lock:
                    if rx_mode == mode:
                        if mode == "topic":
                            rx_topic.extend(data)
                        else:
                            rx_payload.extend(data)

                        rx_remaining -= len(data)

                        if rx_remaining <= 0:
                            rx_mode = None
                            rx_remaining = 0

                continue

            char = ser.read(1)

            if not char:
                continue

            if char == b">" and not line_buffer.strip():
                print("\n[MODEM PROMPT] >", flush=True)
                response_queue.put(">")
                continue

            line_buffer.extend(char)

            if char != b"\n":
                continue

            line = line_buffer.decode(
                "utf-8", errors="replace"
            ).strip()

            line_buffer.clear()

            if not line:
                continue

            print("[MODEM]", line, flush=True)
            response_queue.put(line)

            # ---- connection loss notifications ----
            if (
                line.startswith("+CMQTTCONNLOST:")
                or line.startswith("+CMQTTNONET")
            ):
                print("!! Connection lost reported by modem", flush=True)
                connection_lost.set()

            # ---- incoming message handling ----
            elif line.startswith("+CMQTTRXSTART:"):
                try:
                    values = line.split(":", 1)[1].strip().split(",")

                    with rx_lock:
                        rx_expected_topic = int(values[1])
                        rx_expected_payload = int(values[2])
                        rx_topic = bytearray()
                        rx_payload = bytearray()
                        rx_mode = None
                        rx_remaining = 0

                except Exception as e:
                    print("RXSTART error:", e)

            elif line.startswith("+CMQTTRXTOPIC:"):
                try:
                    length = int(
                        line.split(":", 1)[1].strip().split(",")[1]
                    )

                    with rx_lock:
                        rx_mode = "topic"
                        rx_remaining = length

                except Exception as e:
                    print("RXTOPIC error:", e)

            elif line.startswith("+CMQTTRXPAYLOAD:"):
                try:
                    length = int(
                        line.split(":", 1)[1].strip().split(",")[1]
                    )

                    with rx_lock:
                        rx_mode = "payload"
                        rx_remaining = length

                except Exception as e:
                    print("RXPAYLOAD error:", e)

            elif line.startswith("+CMQTTRXEND:"):
                with rx_lock:
                    topic = rx_topic.decode("utf-8", errors="replace")
                    payload = rx_payload.decode("utf-8", errors="replace")
                    length_ok = (
                        len(rx_topic) == rx_expected_topic
                        and len(rx_payload) == rx_expected_payload
                    )

                if length_ok:
                    print("\n" + "=" * 45)
                    print("INCOMING MQTT MESSAGE")
                    print("Topic   :", topic)
                    print("Payload :", payload)
                    print("=" * 45 + "\n", flush=True)
                else:
                    print("Warning: MQTT received data length mismatch")

        except (serial.SerialException, OSError) as e:
            # The serial port itself is broken: stop and tell the main thread.
            if reader_running:
                print("Serial port failure:", e, flush=True)
                reader_failed.set()
            break

        except Exception as e:
            if reader_running:
                print("Reader error:", e)


reader_thread = threading.Thread(
    target=serial_reader,
    daemon=True
)
reader_thread.start()


# ============================================================
# QUEUE HELPERS
# ============================================================

def drain_queue():
    """Throw away stale modem lines left from earlier commands."""
    while True:
        try:
            response_queue.get_nowait()
        except queue.Empty:
            break


# ============================================================
# WAIT FOR RESPONSE
# ============================================================

def wait_for(expected, timeout=15):
    start = time.time()

    while time.time() - start < timeout:
        try:
            msg = response_queue.get(timeout=0.2)
        except queue.Empty:
            continue

        if msg == "ERROR" or msg.startswith("+CME ERROR"):
            raise RuntimeError(msg)

        if msg == expected or msg.startswith(expected):
            return msg

    raise TimeoutError("Timeout waiting for: " + expected)


# ============================================================
# SEND NORMAL AT COMMAND
# Returns the information lines received before the final OK
# (for example "+CPIN: READY"), joined by newlines.
# ============================================================

def send_at(command, timeout=15, allow_error=False):
    drain_queue()

    print("\n[TX]", command, flush=True)

    ser.write((command + "\r\n").encode())
    ser.flush()

    lines = []
    start = time.time()

    while time.time() - start < timeout:
        try:
            msg = response_queue.get(timeout=0.2)
        except queue.Empty:
            continue

        if msg == "ERROR" or msg.startswith("+CME ERROR"):
            if allow_error:
                return msg
            raise RuntimeError(msg)

        if msg == "OK":
            return "\n".join(lines)

        lines.append(msg)

    raise TimeoutError("No OK for: " + command)


# ============================================================
# SEND PROMPT-BASED MQTT DATA
# ============================================================

def send_prompt_data(command, data, timeout=15):
    drain_queue()

    print("\n[TX]", command, flush=True)

    ser.write((command + "\r\n").encode())
    ser.flush()

    wait_for(">", timeout)

    ser.write(data)
    ser.flush()

    wait_for("OK", timeout)


# ============================================================
# MODEM RESYNC (after a failed publish)
# ============================================================

def resync_modem():
    """
    After a failed prompt-based command the modem may still be waiting
    for data. Give it time to time out, then make sure it answers AT.
    Raises if the modem never answers, which triggers a reconnect.
    """
    print("\nResyncing modem...", flush=True)

    time.sleep(2)
    drain_queue()

    for _ in range(3):
        try:
            send_at("AT", timeout=3)
            print("Modem responding.", flush=True)
            return
        except Exception:
            time.sleep(1)

    raise RuntimeError("Modem not responding after failed publish")


# ============================================================
# SIM AND NETWORK CHECK
# ============================================================

def check_network():
    print("\nChecking SIM...")

    response = send_at("AT+CPIN?")

    if "+CPIN: READY" not in response:
        raise RuntimeError("SIM is not ready: " + response)

    print("SIM ready.")

    for attempt in range(30):
        creg = send_at("AT+CREG?")
        cgreg = send_at("AT+CGREG?")

        m1 = re.search(r"\+CREG:\s*\d+\s*,\s*(\d+)", creg)
        m2 = re.search(r"\+CGREG:\s*\d+\s*,\s*(\d+)", cgreg)

        ok1 = bool(m1) and int(m1.group(1)) in (1, 5)
        ok2 = bool(m2) and int(m2.group(1)) in (1, 5)

        if ok1 and ok2:
            print("Registered on network.")
            return

        print("Waiting for network...", attempt + 1, "/ 30")
        time.sleep(2)

    raise RuntimeError("Network registration failed")


# ============================================================
# MQTT CONNECT / CLEANUP
# ============================================================

def mqtt_connect():
    global mqtt_started

    print("\nStarting MQTT...")

    send_at(f'AT+CGDCONT=1,"IP","{APN}"')

    send_at("AT+CMQTTSTOP", timeout=15, allow_error=True)

    time.sleep(2)

    send_at("AT+CMQTTSTART", timeout=25)
    wait_for("+CMQTTSTART:", 20)
    mqtt_started = True

    send_at(f'AT+CMQTTACCQ={CLIENT_INDEX},"{CLIENT_ID}",0')

    command = (
        f'AT+CMQTTCONNECT={CLIENT_INDEX},'
        f'"tcp://{MQTT_BROKER}:{MQTT_PORT}",60,1'
    )

    send_at(command, timeout=35)

    result = wait_for("+CMQTTCONNECT:", 40)

    if not re.search(r"\+CMQTTCONNECT:\s*0\s*,\s*0", result):
        raise RuntimeError("MQTT connection failed: " + result)

    print("\nMQTT CONNECTED!")


def mqtt_cleanup():
    """Disconnect and stop MQTT. Never raises."""
    global mqtt_started

    for command, timeout in (
        (f"AT+CMQTTDISC={CLIENT_INDEX},10", 10),
        (f"AT+CMQTTREL={CLIENT_INDEX}", 10),
        ("AT+CMQTTSTOP", 15),
    ):
        try:
            send_at(command, timeout=timeout, allow_error=True)
        except Exception as e:
            print("Cleanup warning:", e)

    mqtt_started = False


# ============================================================
# SUBSCRIBE TO PRICE
# ============================================================

def mqtt_subscribe():
    print("\nSubscribing to:", SUBSCRIBE_TOPIC)

    topic = SUBSCRIBE_TOPIC.encode()

    send_prompt_data(
        f"AT+CMQTTSUB={CLIENT_INDEX},{len(topic)},{MQTT_QOS}",
        topic
    )

    result = wait_for("+CMQTTSUB:", 20)

    if not re.search(r"\+CMQTTSUB:\s*0\s*,\s*0", result):
        raise RuntimeError("MQTT subscribe failed: " + result)

    print("Subscribed successfully:", SUBSCRIBE_TOPIC)


# ============================================================
# RECONNECT
# ============================================================

def reconnect():
    print("\n--------------------------------------")
    print(" RECONNECTING")
    print("--------------------------------------", flush=True)

    mqtt_cleanup()

    time.sleep(2)

    check_network()
    mqtt_connect()
    mqtt_subscribe()

    connection_lost.clear()

    print("\nReconnected and subscribed.", flush=True)


# ============================================================
# CREATE DUMMY  DATA
# ============================================================

def create_dummy_payload():
    timestamp = datetime.now(
        timezone.utc
    ).isoformat(timespec="milliseconds").replace("+00:00", "Z")

    data = {
        "Time_Stamp": timestamp,
        "Channel": "SIM1"
    }

    return json.dumps(data, separators=(",", ":"))


# ============================================================
# PUBLISH TANK DATA
# ============================================================

def mqtt_publish(topic_name, payload):
    topic = topic_name.encode("utf-8")
    message = payload.encode("utf-8")

    send_prompt_data(
        f"AT+CMQTTTOPIC={CLIENT_INDEX},{len(topic)}",
        topic
    )

    send_prompt_data(
        f"AT+CMQTTPAYLOAD={CLIENT_INDEX},{len(message)}",
        message
    )

    send_at(
        f"AT+CMQTTPUB={CLIENT_INDEX},{MQTT_QOS},60",
        timeout=30
    )

    result = wait_for("+CMQTTPUB:", 40)

    if not re.search(r"\+CMQTTPUB:\s*0\s*,\s*0", result):
        raise RuntimeError("MQTT publish failed: " + result)

    print("\nTANK DATA PUBLISHED")
    print("Topic:", topic_name)
    print("Payload:", payload)


# ============================================================
# MAIN
# ============================================================

def main():
    global reader_running

    try:
        print("\n======================================")
        print("       A7670G TWO-WAY MQTT TEST")
        print("======================================")

        send_at("AT")
        send_at("ATE0")
        send_at("AT+CMEE=2")

        check_network()

        mqtt_connect()
        mqtt_subscribe()

        print("\n======================================")
        print(" MQTT READY")
        print(f" Publishing: {PUBLISH_TOPIC} every {PUBLISH_INTERVAL} seconds")
        print(f" Receiving : {SUBSCRIBE_TOPIC}")
        print("======================================")

        consecutive_failures = 0
        next_publish = time.monotonic()

        while True:
            if reader_failed.is_set():
                raise RuntimeError("Serial reader stopped; check modem/port")

            # ---- reconnect if the link is down or publishing keeps failing
            if (
                connection_lost.is_set()
                or consecutive_failures >= MAX_PUBLISH_FAILURES
            ):
                try:
                    reconnect()
                    consecutive_failures = 0
                    next_publish = time.monotonic()
                except Exception as e:
                    print("Reconnect failed:", e)
                    print(f"Retrying in {RECONNECT_DELAY} seconds...")
                    time.sleep(RECONNECT_DELAY)
                    continue

            now = time.monotonic()

            if now >= next_publish:
                payload = create_dummy_payload()

                try:
                    mqtt_publish(PUBLISH_TOPIC, payload)
                    consecutive_failures = 0

                except Exception as e:
                    consecutive_failures += 1
                    print(
                        f"Publish error ({consecutive_failures}/"
                        f"{MAX_PUBLISH_FAILURES}):", e
                    )

                    try:
                        resync_modem()
                    except Exception as e2:
                        print("Resync failed:", e2)
                        # Force a reconnect on the next loop pass
                        consecutive_failures = MAX_PUBLISH_FAILURES

                next_publish += PUBLISH_INTERVAL

                # Avoid rapid catch-up publishing after a long delay.
                if next_publish <= time.monotonic():
                    next_publish = time.monotonic() + PUBLISH_INTERVAL

            time.sleep(0.1)

    except KeyboardInterrupt:
        print("\nStopped by user.")

    except Exception as e:
        print("\nPROGRAM ERROR:", e)

    finally:
        if mqtt_started and not reader_failed.is_set():
            print("\nStopping MQTT...")
            mqtt_cleanup()

        reader_running = False

        time.sleep(0.5)

        if ser.is_open:
            ser.close()

        print("Serial port closed.")


if __name__ == "__main__":
    main()
