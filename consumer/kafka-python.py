from kafka import KafkaConsumer

# Consumer configuration
consumer = KafkaConsumer(
    'my_topic',  # subscribe directly to topic
    bootstrap_servers=['localhost:9092'],
    group_id='my_consumer_group_id',
    auto_offset_reset='earliest'
)

print("Consumer is running and subscribed to topic")

try:
    # logic to get messages from topic after subscribing
    for msg in consumer:
        if msg is None:
            continue
        # for successful message
        value = msg.value  # raw bytes, no decoding
        print(f"Received message: {value}")
except KeyboardInterrupt:
    print("Consumer stopped")
finally:
    consumer.close()

# In Confluent Kafka, you use .subscribe() and .poll().

# In kafka-python, you pass the topic name directly when creating the KafkaConsumer and then iterate over it.

# msg.value here is raw bytes (not decoded), just like you asked.