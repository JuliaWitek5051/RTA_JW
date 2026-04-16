from kafka import KafkaConsumer
from collections import Counter, defaultdict
import json

consumer = KafkaConsumer(
    'transactions',
    bootstrap_servers='broker:9092',
    auto_offset_reset='earliest',
    group_id='count-group',
    value_deserializer=lambda x: json.loads(x.decode('utf-8'))
)

store_counts = Counter()
total_amount = defaultdict(float)
msg_count = 0

for message in consumer:
    transaction = message.value
    store = transaction.get('store')
    amount = transaction.get('amount', 0)
    
    # 1. Zwiększamy licznik transakcji dla danego sklepu
    store_counts[store] += 1
    
    # 2. Dodajemy kwotę do sumy dla danego sklepu
    total_amount[store] += amount
    
    # Zwiększamy ogólny licznik wiadomości
    msg_count += 1
    
    # 3. Co 10 wiadomości: wyświetlamy tabelę podsumowującą
    if msg_count % 10 == 0:
        print(f"\n--- RAPORT PO {msg_count} WIADOMOŚCIACH ---")
        print(f"{'SKLEP':<15} | {'LICZBA':<8} | {'SUMA PLN':<10}")
        print("-" * 40)
        
        for s in store_counts:
            print(f"{s:<15} | {store_counts[s]:<8} | {total_amount[s]:>10.2f}")
        print("-" * 40)

# TWÓJ KOD
# Dla każdej wiadomości:
#   1. store_counts[store] += 1
#   2. total_amount[store] += amount
#   3. Co 10 wiadomości: print tabela
