import json
from kafka import KafkaConsumer, KafkaProducer

RAW_TOPIC = "flights-raw"
CLEAN_TOPIC = "flights-clean"
DLQ_TOPIC = "flights-dlq"

REQUIRED_FIELDS = ["ORIGIN_COUNTRY_NAME", "DEST_COUNTRY_NAME", "count"]

consumer = KafkaConsumer(
    RAW_TOPIC,
    bootstrap_servers="localhost:9092",
    group_id="data-quality-group",
    auto_offset_reset="earliest",
    enable_auto_commit=False,
    value_deserializer=lambda v: v.decode("utf-8", errors="replace") if v else "")
producer = KafkaProducer(bootstrap_servers="localhost:9092", value_serializer=lambda v: json.dumps(v).encode("utf-8"))


def clean_country(name):
    if not isinstance(name, str) or not name.strip():
        return None
    name = name.strip()
    if name.islower():
        name = name.title()
    return name


def clean_count(value):
    if isinstance(value, bool):
        return None
    if isinstance(value, int):
        return value
    if isinstance(value, str) and value.strip().isdigit():
        return int(value.strip())
    return None


def validate(raw):
    """returns (clean_record, None) if ok, or (None, reason) if bad"""
    try:
        data = json.loads(raw)
    except json.JSONDecodeError:
        return None, "invalid JSON"

    if not isinstance(data, dict):
        return None, "not a JSON object"

    missing = [f for f in REQUIRED_FIELDS if f not in data]
    if missing:
        return None, f"missing field(s): {', '.join(missing)}"

    origin = clean_country(data["ORIGIN_COUNTRY_NAME"])
    dest = clean_country(data["DEST_COUNTRY_NAME"])
    if origin is None:
        return None, "ORIGIN_COUNTRY_NAME is null or empty"
    if dest is None:
        return None, "DEST_COUNTRY_NAME is null or empty"

    count = clean_count(data["count"])
    if count is None:
        return None, f"count is not a valid integer ({data['count']!r})"
    if count < 0:
        return None, f"count is negative ({count})"
    return {"ORIGIN_COUNTRY_NAME": origin, "DEST_COUNTRY_NAME": dest, "count": count}, None
print("Data quality consumer started, waiting for raw records...")

seen = set()
valid = 0
invalid = 0
reasons = {}

try:
    for msg in consumer:
        raw = msg.value
        record, error = validate(raw)

        if record is not None:
            key = (record["ORIGIN_COUNTRY_NAME"], record["DEST_COUNTRY_NAME"], record["count"])
            if key in seen:
                record, error = None, "duplicate record"
            else:
                seen.add(key)

        if record is not None:
            producer.send(CLEAN_TOPIC, value=record)
            valid += 1
            print(f"[OK]  offset {msg.offset}: {record}")
        else:
            producer.send(DLQ_TOPIC, value={"raw": raw, "error": error, "offset": msg.offset})
            invalid += 1
            reasons[error] = reasons.get(error, 0) + 1
            print(f"[BAD] offset {msg.offset}: {error} -> {raw}")
        producer.flush()
        consumer.commit()

except KeyboardInterrupt:
    print("\nConsumer stopped.")
finally:
    producer.close()
    consumer.close()
    print(f"\nValid: {valid} | Invalid: {invalid}")
    for reason, n in reasons.items():
        print(f"  {n} x {reason}")
