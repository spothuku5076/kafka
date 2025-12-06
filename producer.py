import json
import uuid

from confluent_kafka import Producer

producer_config = {'bootstrap.servers':'localhost:9092'}
producer = Producer(producer_config)

order = {
    "order_id" : str(uuid.uuid1()),
    "user" : 'nicole',
    "item" : "chicken pizza",
    "quantity": 2

}

def delivery_report(err, msg):
    return print(f"Delivery Successful : {msg.value().decode('utf-8')}" if msg else f"Delivery Failed : {err}")
value=json.dumps(order).encode('utf-8')

producer.produce(topic='orders', value=value, callback= delivery_report)
producer.flush()