# /// script
# requires-python = ">=3.9"
# dependencies = ["confluent-kafka[avro,protobuf,json]>=2.16.2", "protobuf"]
# ///
"""Cross-client fixture for kaf's tests: speaks to Kafka and the Schema Registry
through Confluent's own Python client (librdkafka + confluent-kafka serializers).

  confluent_client.py produce BROKERS REGISTRY TOPIC     writes Avro, Protobuf and
        JSON Schema records with Confluent's serializers (subjects TOPIC-value, ...)
  confluent_client.py matrix BROKERS REGISTRY TOPIC    writes all three wire formats
  confluent_client.py consume BROKERS REGISTRY TOPIC FORMAT [--both]   reads TOPIC with
        Confluent's deserializers and prints one JSON object per line

Run with "uv run --script"; needs network access once to fetch the dependencies.
  confluent_client.py check     only imports the dependencies
"""

import json
import sys
import time

from confluent_kafka import Consumer, KafkaError, Producer, TopicPartition
from confluent_kafka.schema_registry import (
    SchemaRegistryClient, header_schema_id_serializer, prefix_schema_id_serializer,
)
from confluent_kafka.schema_registry.avro import AvroDeserializer, AvroSerializer
from confluent_kafka.schema_registry.json_schema import JSONDeserializer, JSONSerializer
from confluent_kafka.schema_registry.protobuf import ProtobufDeserializer, ProtobufSerializer
from confluent_kafka.serialization import MessageField, SerializationContext

AVRO = """{"type":"record","name":"Order","namespace":"x.shop","fields":[
 {"name":"id","type":"long"},
 {"name":"customer","type":["null","string"],"default":null},
 {"name":"amount","type":{"type":"bytes","logicalType":"decimal","precision":10,"scale":2}},
 {"name":"created","type":{"type":"long","logicalType":"timestamp-millis"}},
 {"name":"tags","type":{"type":"array","items":"string"},"default":[]}]}"""

JSON_SCHEMA = """{"title":"User","type":"object","properties":{"name":{"type":"string"},"age":{"type":"integer"}},"required":["name"]}"""

JSON_KEY_SCHEMA = '{"title":"UserKey","type":"object","properties":{"name":{"type":"string"}},"required":["name"]}'

PROTO = """syntax = "proto3";
package x.pay;
message Payment { string id = 1; int64 cents = 2; }
message Refund { string payment_id = 1; }
"""


def proto_classes():
    """Compiles PROTO with protoc from grpcio-tools-free protobuf runtime: build the
    message classes from a FileDescriptorProto instead, so no protoc is needed."""
    from google.protobuf import descriptor_pb2, descriptor_pool, message_factory

    fd = descriptor_pb2.FileDescriptorProto()
    fd.name = "pay.proto"
    fd.package = "x.pay"
    fd.syntax = "proto3"
    for name, fields in (("Payment", [("id", 1, 9), ("cents", 2, 3)]), ("Refund", [("payment_id", 1, 9)])):
        m = fd.message_type.add()
        m.name = name
        for fname, num, typ in fields:
            f = m.field.add()
            f.name, f.number, f.type = fname, num, typ
            f.label = descriptor_pb2.FieldDescriptorProto.LABEL_OPTIONAL
    pool = descriptor_pool.DescriptorPool()
    pool.Add(fd)
    return {
        n: message_factory.GetMessageClass(pool.FindMessageTypeByName("x.pay." + n))
        for n in ("Payment", "Refund")
    }


def produce(brokers, registry, topic, expect_json_422=False):
    """Topics are TOPIC-avro, TOPIC-json and TOPIC-proto (one partition each).

    With expect_json_422 (old Redpanda registries without JSON Schema support) the
    JSON Schema registration must fail with HTTP 422 and TOPIC-json gets no record.
    """
    from decimal import Decimal
    import datetime

    sr = SchemaRegistryClient({"url": registry})
    p = Producer({"bootstrap.servers": brokers})

    avro_topic, json_topic, proto_topic = topic + "-avro", topic + "-json", topic + "-proto"
    ctx = lambda t: SerializationContext(t, MessageField.VALUE)

    avro = AvroSerializer(sr, AVRO)
    for i, (cust, amount) in enumerate([("ada", Decimal("12.50")), (None, Decimal("-0.01"))]):
        v = {"id": i + 1, "customer": cust, "amount": amount,
             "created": datetime.datetime(2024, 1, 1, 0, 0, i, tzinfo=datetime.timezone.utc), "tags": ["a", "b"][: i + 1]}
        p.produce(avro_topic, value=avro(v, ctx(avro_topic)))

    js = JSONSerializer(JSON_SCHEMA, sr, conf={"auto.register.schemas": True})
    if expect_json_422:
        from confluent_kafka.schema_registry.error import SchemaRegistryError

        try:
            js({"name": "ada", "age": 36}, ctx(json_topic))
        except SchemaRegistryError as e:
            if e.http_status_code != 422:
                raise
        else:
            raise SystemExit("expected HTTP 422 for JSON Schema, but the registry accepted it")
    else:
        p.produce(json_topic, value=js({"name": "ada", "age": 36}, ctx(json_topic)))

    cls = proto_classes()
    pay = ProtobufSerializer(cls["Payment"], sr, {"use.deprecated.format": False})
    p.produce(proto_topic, value=pay(cls["Payment"](id="p1", cents=250), ctx(proto_topic)))
    ref = ProtobufSerializer(cls["Refund"], sr, {"use.deprecated.format": False})
    p.produce(proto_topic, value=ref(cls["Refund"](payment_id="p1"), ctx(proto_topic)))
    p.flush(30)


def matrix(brokers, registry, base):
    """Produce both sides with Confluent's wire encoders, independently of kaf."""
    sr = SchemaRegistryClient({"url": registry})
    formats = sorted(sr.get_schema_types())
    if formats != ["AVRO", "JSON", "PROTOBUF"]:
        raise SystemExit(f"Update the codec matrix for the registry's formats: {formats}")
    p = Producer({"bootstrap.servers": brokers})
    cls = proto_classes()
    name_schema = '{"type":"record","name":"User","fields":[{"name":"name","type":"string"}]}'

    def guid_prefix(payload, ctx, schema_id):
        return schema_id.guid_to_bytes() + payload

    for framing in (prefix_schema_id_serializer, guid_prefix, header_schema_id_serializer):
        conf = {"schema.id.serializer": framing}
        for fmt in ("avro", "bytes", "json", "protobuf"):
            topic = base + "-" + fmt
            headers = []
            parts = []
            for field, name in [(MessageField.KEY, "key-123"), (MessageField.VALUE, "val-456")]:
                ctx = SerializationContext(topic, field, headers)
                if fmt == "avro":
                    data = AvroSerializer(sr, name_schema, conf=conf)({"name": name}, ctx)
                elif fmt == "bytes":
                    # Even without a prefix, exceed the Python Avro reader's 5-byte cutoff.
                    data = AvroSerializer(sr, '"bytes"', conf=conf)(name.encode() + b"\xff", ctx)
                elif fmt == "json":
                    schema = JSON_KEY_SCHEMA if field == MessageField.KEY else JSON_SCHEMA
                    data = JSONSerializer(schema, sr, conf=conf)({"name": name}, ctx)
                else:
                    # Different index paths on the same record: [0] and [1].
                    msg = (cls["Payment"](id=name, cents=250) if field == MessageField.KEY
                           else cls["Refund"](payment_id=name))
                    data = ProtobufSerializer(type(msg), sr, conf)(msg, ctx)
                parts.append(data)
            p.produce(topic, key=parts[0], value=parts[1], headers=headers)
    if p.flush(30):
        raise SystemExit("timed out producing the codec matrix")


def consume(brokers, registry, topic, fmt, both=False):
    """Reads TOPIC (partition 0) with Confluent's deserializers; JSON lines out."""
    from google.protobuf.json_format import MessageToDict

    if fmt == "proto":
        fmt = "protobuf"

    sr = SchemaRegistryClient({"url": registry})
    c = Consumer({"bootstrap.servers": brokers, "group.id": "kaf-cross-" + topic,
                  "enable.auto.commit": False, "auto.offset.reset": "earliest",
                  "enable.partition.eof": True})
    if fmt in ("avro", "bytes"):
        de = AvroDeserializer(sr)
    elif fmt == "json":
        de = JSONDeserializer(None, schema_registry_client=sr)
    elif fmt == "protobuf":
        cls = proto_classes()
        de = ProtobufDeserializer(cls["Refund" if both else "Payment"])
    else:
        raise SystemExit("unknown format " + fmt)
    key_de = ProtobufDeserializer(cls["Payment"]) if both and fmt == "protobuf" else de

    def as_json(value):
        if fmt == "protobuf":
            return MessageToDict(value)
        if fmt == "bytes":
            return value.decode("latin-1")
        return value

    # The producer has finished. Wait for the broker's end-of-partition:
    # two empty polls during metadata discovery are not EOF.
    try:
        c.assign([TopicPartition(topic, 0, 0)])
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline:
            m = c.poll(1.0)
            if m is None:
                continue
            if m.error():
                if m.error().code() == KafkaError._PARTITION_EOF:
                    return
                raise SystemExit(str(m.error()))
            v = de(m.value(), SerializationContext(topic, MessageField.VALUE, m.headers()))
            v = as_json(v)
            if both:
                key = key_de(m.key(), SerializationContext(topic, MessageField.KEY, m.headers()))
                v = {"key": as_json(key), "value": v}
            print(json.dumps(v, default=str))
        raise SystemExit(f"{topic}: timed out waiting for partition EOF")
    finally:
        c.close()


if __name__ == "__main__":
    cmd = sys.argv[1]
    if cmd == "produce":
        produce(*sys.argv[2:5], expect_json_422="--expect-json-422" in sys.argv[5:])
    elif cmd == "check":
        print("ok")
    elif cmd == "matrix":
        matrix(*sys.argv[2:5])
    elif cmd == "consume":
        consume(*sys.argv[2:6], both="--both" in sys.argv[6:])
    else:
        raise SystemExit(__doc__)
