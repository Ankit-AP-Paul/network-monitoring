import sys
import json
import os
from datetime import datetime, timezone
from confluent_kafka import Producer
from dotenv import load_dotenv

load_dotenv()

KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "tcp-events")

conf = {
    "bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP_SERVERS", "10.33.103.211:9092"),
    "client.id":         "tcptracer-producer",
    "acks":              "all",
    "retries":           3,
    "retry.backoff.ms":  500,
}

EVENT_TYPE = {
    "A": "accept",
    "C": "connect",
    "X": "close",
}

def parse_line(line: str) -> dict | None:
    line = line.strip()
    if not line or line.startswith("T "): 
        return None

    parts = line.split()
    if len(parts) < 8:
        return None

    event_char, pid, comm, ip_ver, saddr, daddr, sport, dport = parts[:8]

    return {
        "event":      EVENT_TYPE.get(event_char, event_char),
        "pid":        int(pid),
        "comm":       comm,
        "ip_version": int(ip_ver),
        "src_addr":   saddr,
        "dst_addr":   daddr,
        "src_port":   int(sport),
        "dst_port":   int(dport),
        "timestamp":  datetime.now(timezone.utc).isoformat(),
    }

def delivery_report(err, msg):
    if err is not None:
        print(f"  ✗ Delivery failed: {err}", file=sys.stderr)
    else:
        payload = json.loads(msg.value())
        print(
            f"  ✓ [{payload['event'].upper():7}] "
            f"pid={payload['pid']} comm={payload['comm']} "
            f"{payload['src_addr']}:{payload['src_port']} → "
            f"{payload['dst_addr']}:{payload['dst_port']} "
            f"| partition={msg.partition()} offset={msg.offset()}"
        )

def main():
    producer = Producer(conf)
    print(f"[*] Kafka broker : {conf['bootstrap.servers']}")
    print(f"[*] Topic        : {KAFKA_TOPIC}")
    print("[*] Reading tcptracer output from stdin (Ctrl+C to stop)...\n")

    try:
        for raw_line in sys.stdin:
            producer.poll(0)

            event = parse_line(raw_line)
            if event is None:
                continue

            key   = f"{event['src_addr']}:{event['src_port']}"
            value = json.dumps(event).encode("utf-8")

            producer.produce(
                topic    = KAFKA_TOPIC,
                key      = key,
                value    = value,
                callback = delivery_report,
            )

    except KeyboardInterrupt:
        print("\n[*] Stopped by user.")

    finally:
        print(f"[*] Flushing remaining messages...")
        remaining = producer.flush(timeout=10)
        if remaining:
            print(f"  ✗ {remaining} message(s) failed to deliver.", file=sys.stderr)
        else:
            print("  ✓ All messages delivered.")


if __name__ == "__main__":
    main()