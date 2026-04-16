from kafka import KafkaConsumer
import json

consumer = KafkaConsumer(
    'transactions',
    bootstrap_servers='broker:9092',
    value_deserializer=lambda x: json.loads(x.decode('utf-8')),
    auto_offset_reset='earliest'
)

for message in consumer:
    transaction = message.value
    amount = transaction.get('amount', 0)
    
    # Logika oceny ryzyka
    if amount > 3000:
        risk_level = "HIGH"
    elif amount > 1000:
        risk_level = "MEDIUM"
    else:
        risk_level = "LOW"
    
    transaction['risk_level'] = risk_level
    
    print(f"Transakcja: {transaction}")
    time.sleep(1)
