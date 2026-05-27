#importing useful libraries. for datat handling, and http requests
import json
import random
import time
import requests
import os
from datetime import datetime
from dotenv import load_dotenv
from confluent_kafka import Producer

# Loading credentials from the .env file as hardcoding api keys in source code is malpractice
load_dotenv()
API_KEY = os.getenv('ALPHA_VANTAGE_KEY')
BOOTSTRAP = os.getenv('CONFLUENT_BOOTSTRAP')
CONFLUENT_KEY = os.getenv('CONFLUENT_API_KEY')
CONFLUENT_SECRET = os.getenv('CONFLUENT_API_SECRET')

# using SASL_SSL authentication to connect to confluent cloud kafka 
producer = Producer({
    'bootstrap.servers': BOOTSTRAP,
    'security.protocol': 'SASL_SSL',
    'sasl.mechanisms': 'PLAIN',
    'sasl.username': CONFLUENT_KEY,
    'sasl.password': CONFLUENT_SECRET,
    'log_level': 0 #suppresses internal Kafka client telemetry logs
})

# These are the Symbols that are being tracked live from alphavantage api
SYMBOLS = ['AAPL', 'GOOGL', 'MSFT', 'AMZN', 'TSLA', 'META', 'NVDA', 'AMD']
# Simulated trade metadata that are randomised per trade event
EXCHANGES = ['NYSE', 'NASDAQ', 'LSE', 'EURONEXT']
ACTIONS = ['buy', 'sell']
TRADERS = ['algo_trader', 'retail_investor', 'hedge_fund', 'market_maker']

#Calls Alpha Vantage GLOBAL_QUOTE endpoint for a given symbol
def fetch_quote(symbol):
    url = f'https://www.alphavantage.co/query'
    params = {
        'function': 'GLOBAL_QUOTE',
        'symbol': symbol,
        'apikey': API_KEY
    }
    response = requests.get(url, params=params)
    data = response.json()

    quote = data.get('Global Quote', {})
    if not quote:
        #Returns None if request is outside of market hours or when the free tier limit is reached(25 calls per day)
        return None

    #Returns price, percentage change and volume if quote is found
    return {
        'symbol': symbol,
        'price': float(quote.get('05. price', 0)),
        'change_pct': quote.get('10. change percent', '0%').replace('%', ''),
        'volume': int(quote.get('06. volume', 0))
    }

#Builds a trade event from a live quote to simulate a realistic order flow on the stocks exchange
def generate_trade(quote):
    return {
        'trade_id': random.randint(10000, 99999),
        'symbol': quote['symbol'],
        'price': quote['price'],
        'change_pct': float(quote['change_pct']),
        'quantity': random.randint(1, 100),
        'action': random.choice(ACTIONS),
        'exchange': random.choice(EXCHANGES),
        'trader_type': random.choice(TRADERS),
        'volume': quote['volume'],
        'timestamp': datetime.now().isoformat()
    }

#let usern know if quote retrieved is good or bad
def delivery_report(err, msg):
    if err:
        print(f'❌ Delivery failed: {err}')
    else:
        icon = '⚠️' if 'dlq' in msg.topic() else '✅'
        print(f'{icon} Sent → {msg.topic()} | offset {msg.offset()}')

print("📈 Trading pipeline started\n")

# Track which symbol to fetch next
symbol_index = 0

try:
    while True:
        # Cycle through symbols in order
        # Using modulo ensures we loop back to the start after AMD
        symbol = SYMBOLS[symbol_index % len(SYMBOLS)]
        symbol_index += 1

        print(f"🔍 Fetching quote for {symbol}...")
        quote = fetch_quote(symbol)

        if quote and quote['price'] > 0:
            # Intentionally injecting bad messages 10% of the time to test DLQ handling to verify the DLQ correctly catches and routes bad data. In production, bad data would arrive naturally from upstream systems so this simulates that without relying on real failures occurring
            if random.random() < 0.1:
                bad_payloads = [
                    "not-json-at-all", # unparseable JSON
                    json.dumps({"trade_id": None, "symbol": None}), # missing required fields
                    json.dumps({ # negative price this a business logic violation
                        "trade_id": 99999,
                        "symbol": symbol,
                        "price": -999.99,
                        "quantity": 1,
                        "action": "buy",
                        "exchange": "NYSE",
                        "trader_type": "algo_trader",
                        "volume": 1000,
                        "change_pct": 0.0,
                        "timestamp": datetime.now().isoformat()
                    })
                ]
                payload = random.choice(bad_payloads)
                producer.produce(
                    topic='orders',
                    value=payload.encode('utf-8'),
                    callback=delivery_report
                )
                print(f"⚠️ Sent bad message for {symbol}")
            else:
                # This is a valid trade so enrich with random exchange, action and quantity. Then publish it to the Kafka orders topic
                trade = generate_trade(quote)
                producer.produce(
                    topic='orders',
                    value=json.dumps(trade).encode('utf-8'),
                    callback=delivery_report
                )
                print(f"📊 {trade['symbol']} | ${trade['price']} | {trade['action'].upper()} | {trade['quantity']} shares | {trade['exchange']}\n")
            
            # delivers message before moving to the next symbol

            producer.flush()
        else:
            print(f"⚠️ No data for {symbol} — skipping\n")

        # 15 seconds between callsrespecting Alpha vantager free tier limit by not burning credit quickly
        time.sleep(15)

except KeyboardInterrupt:
    print("\n🛑 Producer stopped.")