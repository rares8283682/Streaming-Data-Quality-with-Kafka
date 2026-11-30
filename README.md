# Kafka Streaming & Data Quality Lab

## Context
In real-world streaming systems, data is often **dirty, inconsistent, and unreliable**.
This lab simulates a realistic Kafka streaming pipeline where students must **clean and validate streaming JSON data**.



## TO DO
Your consumer must:

Parse JSON safely

Validate schema and data types

Detect invalid records

Route records to the appropriate Kafka topic

## Constraints

You must not modify the producer

You must not modify the input files

Your consumer must not crash on bad data


---

## My Solution

### Topics
| Topic | What goes in it |
| :--- | :--- |
| `flights-raw` | every line of `flights_summary.json`, exactly as it is (written by `producer.py`) |
| `flights-clean` | records that passed validation, cleaned to the 3 expected fields |
| `flights-dlq` | rejected records (dead letter queue): `{"raw": ..., "error": ..., "offset": ...}` |

### How to run
```bash
docker compose up -d
docker compose exec kafka kafka-topics --bootstrap-server kafka:29092 --create --topic flights-raw --partitions 1 --replication-factor 1
docker compose exec kafka kafka-topics --bootstrap-server kafka:29092 --create --topic flights-clean --partitions 1 --replication-factor 1
docker compose exec kafka kafka-topics --bootstrap-server kafka:29092 --create --topic flights-dlq --partitions 1 --replication-factor 1

python3 consumer.py   # terminal 1
python3 producer.py   # terminal 2
```

Check the output topics:
```bash
docker compose exec kafka kafka-console-consumer --bootstrap-server kafka:29092 --topic flights-clean --from-beginning
docker compose exec kafka kafka-console-consumer --bootstrap-server kafka:29092 --topic flights-dlq --from-beginning
```

### Validation rules
A record is **valid** if:
- the line is valid JSON and it is an object
- it has `ORIGIN_COUNTRY_NAME`, `DEST_COUNTRY_NAME` and `count`
- both country names are non-empty strings
- `count` is an integer `>= 0`

Small problems I **fix** instead of rejecting:
- `count` sent as a numeric string (`"1"`, `"39"`, `"619 "`) is converted to an int
- lowercase country names (`"croatia"`) are capitalized
- extra fields (`extra`, `note`, `source`, `schema_version`) are dropped so the clean topic always has the same schema

Everything else goes to the **DLQ** with a reason:
- invalid JSON (`THIS_IS_NOT_JSON`, `BROKEN_JSON_LINE`, a line missing its closing `}`)
- missing fields (including the nested `route` format, which doesn't follow the schema)
- null / empty country
- null, text (`"sixty-two"`, `"one thousand"`) or negative `count`
- duplicates (same origin, destination and count already seen)

### Result on the given file
56 lines in total: **36 sent to `flights-clean`** and **20 sent to `flights-dlq`**, and the consumer never crashed.

### Design choices
- **The consumer can't crash on bad data:** the value is decoded as plain text and parsed with `json.loads` inside a `try/except`. If the deserializer parsed JSON itself, one broken line would crash the loop.
- **Nothing is silently lost:** bad records go to the DLQ with the original text and the reason, so they can be looked at or replayed later.
- **Manual offset commit** (`enable_auto_commit=False`): the offset is committed only after the record was routed, so if the consumer crashes it re-reads the record instead of skipping it (at-least-once).
- **Duplicates** are detected with an in-memory set, so this only works while the consumer is running. A real system would keep this state in a database or use Kafka Streams.