import uuid
from confluent_kafka import Producer
import json

producer_config = {
    'bootstrap.servers': 'localhost:9092'
}
producer = Producer(producer_config)

def delivery_report(err, msg):
    """ Called once for each message produced to indicate delivery result.
    to monitor it may help
    """
    if err:
        print(f"Message delivery failed: {err}")
    else:
        print(f"Message delivered to {msg.value().decode('utf-8')}")

order= {
    # this uuid is just to get unique id automatically
    "order_id": str(uuid.uuid4()),
    "user": "sandeep",
    "item": "Biryani",
    "quantity": 1
}

# this below will turn the json to string  and encode to bytes which kafka actually understands and can handle
#  we call this serializable_message
value_for_kafka = json.dumps(order).encode("utf-8")

producer.produce(
    topic="orders_topic",
    value=value_for_kafka,
    callback=delivery_report
)

# instead of sending each message one by one it flushes kind of 10 messages at a time
# it gonne forces the messages to kafka otherwise some events may be missed in middle
producer.flush()