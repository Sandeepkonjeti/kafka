# first connect to kafka broker so that we can subscibe and lsiten the messages
from confluent_kafka import Consumer

consumer_config = {
    'bootstrap.servers': 'localhost:9092',
    'group.id': 'my_conusumer_group_id',
    'auto.offset.reset': 'earliest'
}

consumer = Consumer(consumer_config)

consumer.subscribe(["my_topic"])

print("Consumer is running and subscribed to topic")

try:
    # logic to get messages from topic after subscribing
    while True:
        msg = consumer.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            print("Consumer error: {}".format(msg.error()))
            continue
        #for scucessfull message below for not above
        value = msg.value().decode('utf-8')
except KeyboardInterrupt:
    print("Consumer stopped")
finally:
    consumer.close()