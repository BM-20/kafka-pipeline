# importing useful libraries. for datat handling, and http requests
import json
import os
import pandas as pd
from datetime import datetime
from collections import defaultdict
from confluent_kafka import Consumer, Producer
from google.cloud import storage
from dotenv import load_dotenv

# Loading confluent cloud credentials from .env file
load_dotenv()

BOOTSTRAP = os.getenv('CONFLUENT_BOOTSTRAP')
CONFLUENT_KEY = os.getenv('CONFLUENT_API_KEY')
CONFLUENT_SECRET = os.getenv('CONFLUENT_API_SECRET')

# connects to Confluent Cloud using SASL_SSL authentication
consumer = Consumer({
    'bootstrap.servers': BOOTSTRAP,
    'auto.offset.reset': 'earliest', # replays all messages if consumer group is new
    'enable.auto.commit': True, # offsets committed automatically after each poll
    'group.id': 'trading-group-fresh-3',
    'security.protocol': 'SASL_SSL',
    'sasl.mechanisms': 'PLAIN',
    'sasl.username': CONFLUENT_KEY,
    'sasl.password': CONFLUENT_SECRET,
    'log_level': 0
})

# seperate kakfa producer used to to publish rejected messages to the DLQ topic
dlq_producer = Producer({
    'bootstrap.servers': BOOTSTRAP,
    'security.protocol': 'SASL_SSL',
    'sasl.mechanisms': 'PLAIN',
    'sasl.username': CONFLUENT_KEY,
    'sasl.password': CONFLUENT_SECRET,
    'log_level': 0
})

os.makedirs('data/raw', exist_ok=True) # valid trades output folder
os.makedirs('data/dlq', exist_ok=True) # rejected messages folder

# Authenticate with GCP using service account key, in production this would use GCP Secret Manager instead
os.environ["GOOGLE_APPLICATION_CREDENTIALS"] = "gcp-key.json"
GCS_BUCKET = "kafka-orders-bm" 

# Uploads a local file to Google Cloud Storage this is called after every Parquet flush to sync local data to the cloud bucket. the BigQuery external table reads directly from this bucket
def upload_to_gcs(local_path, destination_blob):
    client = storage.Client()
    bucket = client.bucket(GCS_BUCKET)
    blob = bucket.blob(destination_blob)
    blob.upload_from_filename(local_path)
    print(f"☁️  Uploaded → gs://{GCS_BUCKET}/{destination_blob}") 

buffer = [] #in memory buffer that has valid trades
dlq_buffer = [] # in memory buffer that has rejected messages
FLUSH_EVERY = 10 # number of records before flushing to disk and GCS
total_orders = 0
dlq_count = 0

# aggregates that reset on each restart
revenue_by_symbol = defaultdict(float)
trades_by_action = defaultdict(int)
trades_by_exchange = defaultdict(int)

# Validates a parsed trade event against required fields and business rules, returns (True, None) if order is valid, or (False, reason) if the order is invalid
def validate_order(order):
    required = ['trade_id', 'symbol', 'price', 'quantity', 
                'action', 'exchange', 'trader_type', 'volume', 
                'change_pct', 'timestamp']
    for field in required:
        if field not in order or order[field] is None:
            return False, f"Missing/null field: {field}"
    if order['price'] <= 0:
        return False, f"Invalid price: {order['price']}"
    if order['quantity'] <= 0:
        return False, f"Invalid quantity: {order['quantity']}"
    return True, None

# Called when buffer reaches FLUSH_EVERY records or when the consumer.py file is stopped via Ctrl+C in local terminal
def flush_to_parquet(records, folder, label):
    df = pd.DataFrame(records)
    date_str = datetime.now().strftime('%Y%m%d_%H%M%S')
    filename = f'orders_{date_str}.parquet'
    local_path = f'data/{folder}/{filename}'
    df.to_parquet(local_path, index=False)
    print(f"\n💾 Saved locally → {local_path}")

    # Sync to GCS so BigQuery external table picks up the new data
    gcs_path = f'{folder}/{filename}'
    upload_to_gcs(local_path, gcs_path)

# Publishes a rejected message to the orders-dlq Kafka topic with a rejection reason and timestamp
def send_to_dlq(raw_value, reason):
    payload = json.dumps({
        'raw': raw_value,
        'reason': reason,
        'timestamp': datetime.now().isoformat()
    })
    dlq_producer.produce(
        topic='orders-dlq',
        value=payload.encode('utf-8')
    )
    dlq_producer.flush()

consumer.subscribe(['orders'])
print("✅ Subscribed to orders topic")
print("👂 Consumer listening...\n")

try:
    while True:
        msg = consumer.poll(timeout=1.0)
        if msg is None:
            continue
        if msg.error():
            print(f"❌ Kafka error: {msg.error()}")
            continue

        raw = msg.value().decode('utf-8')

        #check message is valid JSON
        try:
            order = json.loads(raw)
        except json.JSONDecodeError:
            reason = "Invalid JSON"
            print(f"⚠️  DLQ → {reason}: {raw[:50]}")
            send_to_dlq(raw, reason)
            dlq_count += 1
            dlq_buffer.append({'raw': raw, 'reason': reason,
                                'timestamp': datetime.now().isoformat()})
            continue

        # check required fields and business rules
        is_valid, reason = validate_order(order)
        if not is_valid:
            print(f"⚠️  DLQ → {reason}")
            send_to_dlq(raw, reason)
            dlq_count += 1
            dlq_buffer.append({'raw': raw, 'reason': reason,
                                'timestamp': datetime.now().isoformat()})
            if len(dlq_buffer) >= FLUSH_EVERY:
                flush_to_parquet(dlq_buffer, 'dlq', 'DLQ records')
                dlq_buffer.clear()
            continue

        # validates trade, add to buffer and update in memory aggregates
        buffer.append(order)
        total_orders += 1
        revenue_by_symbol[order['symbol']] += order['price'] * order['quantity']
        trades_by_action[order['action']] += 1
        trades_by_exchange[order['exchange']] += 1
        

        print(f"📥 {order['symbol']} | ${order['price']} | {order['action']} | {order['quantity']} shares")
        
        # Flush buffer to Parquet and GCS every FLUSH_EVERY valid trades
        if len(buffer) >= FLUSH_EVERY:
            flush_to_parquet(buffer, 'raw', 'valid orders')
            buffer.clear()
        
        # Print live stats every 5 trades
        if total_orders % 5 == 0:
            print(f"""
━━━━━━━━━━━━━━━━━━━━━━━━━━━━
📊 LIVE STATS (after {total_orders} trades)
⚠️  DLQ count: {dlq_count}
━━━━━━━━━━━━━━━━━━━━━━━━━━━━
💹 Volume by symbol:
{chr(10).join(f"   {k}: ${v:,.2f}" for k, v in sorted(revenue_by_symbol.items(), key=lambda x: -x[1]))}
📈 Buys vs Sells:
{chr(10).join(f"   {k}: {v}" for k, v in sorted(trades_by_action.items(), key=lambda x: -x[1]))}
🏛️  By exchange:
{chr(10).join(f"   {k}: {v}" for k, v in sorted(trades_by_exchange.items(), key=lambda x: -x[1]))}
━━━━━━━━━━━━━━━━━━━━━━━━━━━━
""")

except KeyboardInterrupt:
    # Flush any remaining buffered records before exiting
    if buffer:
        flush_to_parquet(buffer, 'raw', 'valid orders')
    if dlq_buffer:
        flush_to_parquet(dlq_buffer, 'dlq', 'DLQ records')
    print("\n🛑 Consumer stopped.")
    #release the consumer group offset
finally:
    consumer.close()