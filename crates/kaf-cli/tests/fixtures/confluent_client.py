# /// script
# requires-python = ">=3.9"
# dependencies = ["confluent-kafka[avro,protobuf,json]>=2.11", "protobuf"]
# ///
"""Cross-client fixture for kaf's tests: speaks to Kafka and the Schema Registry
through Confluent's own Python client (librdkafka + confluent-kafka serializers).

  confluent_client.py produce BROKERS REGISTRY TOPIC     writes Avro, Protobuf and
        JSON Schema records with Confluent's serializers (subjects TOPIC-value, ...)
  confluent_client.py consume BROKERS REGISTRY TOPIC FORMAT   reads TOPIC with
        Confluent's deserializers and prints one JSON object per line

Run with "uv run --script"; needs network access once to fetch the dependencies.
  confluent_client.py check     only imports the dependencies
"""

import json
import sys
import time

from confluent_kafka import Consumer, KafkaError, Producer, TopicPartition
from confluent_kafka.schema_registry import SchemaRegistryClient, SchemaReference, Schema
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


def consume(brokers, registry, topic, fmt):
    """Reads TOPIC (partition 0) with Confluent's deserializers; JSON lines out."""
    from google.protobuf.json_format import MessageToDict

    sr = SchemaRegistryClient({"url": registry})
    c = Consumer({"bootstrap.servers": brokers, "group.id": "kaf-cross-" + topic,
                  "enable.auto.commit": False, "auto.offset.reset": "earliest",
                  "enable.partition.eof": True})
    if fmt == "avro":
        de = AvroDeserializer(sr)
    elif fmt == "json":
        de = JSONDeserializer(None, schema_registry_client=sr)
    elif fmt == "proto":
        de = ProtobufDeserializer(proto_classes()["Payment"], {"use.deprecated.format": False})
    else:
        raise SystemExit("unknown format " + fmt)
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
            v = de(m.value(), SerializationContext(topic, MessageField.VALUE))
            print(json.dumps(MessageToDict(v) if fmt == "proto" else v, default=str))
        raise SystemExit(f"{topic}: timed out waiting for partition EOF")
    finally:
        c.close()


if __name__ == "__main__":
    cmd = sys.argv[1]
    if cmd == "produce":
        produce(*sys.argv[2:5], expect_json_422="--expect-json-422" in sys.argv[5:])
    elif cmd == "check":
        print("ok")
    elif cmd == "consume":
        consume(*sys.argv[2:6])
    else:
        raise SystemExit(__doc__)
