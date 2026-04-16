from kafka import KafkaConsumer, KafkaProducer
import json
from datetime import datetime

# 1. Funkcja scoringująca (którą przygotowaliśmy wcześniej)
def score_transaction(tx):
    score = 0
    rules = []
    
    amount = tx.get('amount', 0)
    category = tx.get('category', '')
    ts_str = tx.get('timestamp', '')
    
    if amount > 3000:
        score += 3
        rules.append('R1')
    if category == 'elektronika' and amount > 1500:
        score += 2
        rules.append('R2')
    try:
        dt = datetime.fromisoformat(ts_str)
        if dt.hour < 6:
            score += 2
            rules.append('R3')
    except:
        pass
        
    return score, rules

# 2. Konfiguracja Konsumenta i Producenta
consumer = KafkaConsumer(
    'transactions', 
    bootstrap_servers='broker:9092',
    auto_offset_reset='earliest', 
    group_id='scoring-group',
    value_deserializer=lambda x: json.loads(x.decode('utf-8'))
)

alert_producer = KafkaProducer(
    bootstrap_servers='broker:9092',
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

print("System scoringowy uruchomiony. Czekam na transakcje...")

# 3. Główna pętla przetwarzania
for message in consumer:
    tx = message.value
    score, rules = score_transaction(tx)
    
    # Dodajemy informacje o scoringu do transakcji
    tx['score'] = score
    tx['rules'] = rules
    
    # Jeśli suma punktów >= 3 -> wysyłamy ALERT
    if score >= 3:
        print(f"!!! ALERT !!! Wykryto podejrzaną transakcję (Score: {score}, Reguły: {rules})")
        print(f"Dane: {tx}")
        
        # Wysyłamy wzbogaconą transakcję do tematu 'alerts'
        alert_producer.send('alerts', value=tx)
    else:
        print(f"Transakcja bezpieczna (Score: {score})")
