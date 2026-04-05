import json
import uuid
from kafka import KafkaProducer

# Producer configuration
producer = KafkaProducer(
    bootstrap_servers=['localhost:9092']
)

# Sample order message
order = {
    "order_id": str(uuid.uuid4()),
    "user": "sandeep",
    "item": "Biryani",
    "quantity": 1
}

## this below dumps will turn the json to string
# and encode will turn the string to bytes which kafka actually understands and can handle
#  we call this serializable_message
value_for_kafka = json.dumps(order).encode("utf-8")

# Send message
producer.send(
    'orders_topic',
    key=b'order123',
    value=value_for_kafka
)

# Ensure delivery
# instead of sending each message one by one it flushes remaining messages at a time
# it gonna forces the messages to kafka otherwise some events may be missed in the end
producer.flush()
producer.close()
