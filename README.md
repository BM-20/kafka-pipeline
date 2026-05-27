# Stock Trading Pipeline with Apache Kafka

A streaming data pipeline that ingests real time stock trading data through Kafka and serves analytics via dbt (data build tools) and Looker Studio.



## Project Overview

This pipeline ingests live stock quotes for 8 symbols which are AAPL, GOOGL, MSFT, AMZN, TSLA, META, NVDA and AMD from the Alpha Vantage API every 15 seconds. 
Trade events are published to a Confluent Cloud Kafka topic from a GCP VM, then they are processed by a Google Dataflow job using Apache Beam, and then written to buckets located on Google Cloud Storage. 
Invalid messages are sent to a dead letter queue (DLQ) topic with a rejection reason attached with it.

A dbt transformation layer on BigQuery produces cleaned staging and mart models with automated data quality tests and full lineage documentation. The mart models feed a Looker Studio dashboard that visualises trading activity across symbols and exchanges.


### Architecture

```
Alpha Vantage API
        │
        ▼
GCP VM (producer.py)
        │
        ▼
Confluent Cloud (Kafka)
   orders topic and orders dlq topic
        │
        ▼
Google Dataflow (Apache Beam)
   dataflow_pipeline.py
        ├── valid trades ──► GCS (dataflow-output/) ──► BigQuery (raw)
        │                                                      │
        │                                                     dbt
        │                                                      ├── stg_stocks
        │                                                      ├── volume_by_symbol
        │                                                      ├── trades_by_exchange
        │                                                      └── dlq_summary
        │                                                      │
        │                                                 Looker Studio
        └── invalid trades ► DLQ topic ──► GCS (dlq/)
```
<br>

### Stack


| Component | Tool |
|---|---|
| Market data | Alpha Vantage API |
| Message broker | Confluent Cloud (managed Kafka) |
| Producer | Python on GCP VM (e2 micro model) |
| Stream processor | Google Dataflow |
| Storage format| JSON (Dataflow output) / Parquet (local consumer.py) |
| Cloud storage | Google Cloud Storage |
| Analytics | BigQuery (external table) |
| Transformations | dbt (BigQuery adapter) |
| Visualisation | Looker Studio |



<br>

# Environment Setup

### Prerequisites

- Python 3.8+
- A GCP project with Dataflow, GCS, and BigQuery APIs enabled
- A Confluent Cloud account with a Kafka cluster
- An Alpha Vantage API key
- A GCP service account key (`gcp-key.json`) with the necessary IAM permissions

### Environment Variables

Before running any component, export the following environment variables:

```bash
export ALPHA_VANTAGE_API_KEY="your_alpha_vantage_key"
export CONFLUENT_BOOTSTRAP="your_bootstrap_server"
export CONFLUENT_API_KEY="your_confluent_api_key"
export CONFLUENT_API_SECRET="your_confluent_api_secret"
export GOOGLE_APPLICATION_CREDENTIALS="/path/to/gcp-key.json"
```

### Install Dependencies

```bash
pip install apache-beam[gcp] confluent-kafka requests dbt-bigquery
```

<br>

## Project Implementation

The producer runs on a GCP e2 micro VM and polls the Alpha Vantage API at a set interval, constructing trade event payloads for 8 stock symbols. To simulate real world data quality issues, a portion (10%) of messages are intentionally malformed before being published to the Confluent Cloud `orders` Kafka topic.

The Apache Beam pipeline subscribes to the `orders` topic and applies the following transformations:

1. Parse
2. Validate
3. Route

A dbt project sits on top of the raw BigQuery table to clean, test, and transform the data across two layers.

| Model               | Layer   | Description                                                                 |
|---------------------|---------|-----------------------------------------------------------------------------|
| `stg_stocks`        | Staging | Cleans raw trades |
| `volume_by_symbol`  | Mart    | Total volume, average price, and buy/sell breakdown by stock symbol         |
| `trades_by_exchange`| Mart    | Trade volume and activity breakdown by exchange                             |
| `dlq_summary`       | Mart    | summary of total trades, buys, sells, and total volume        |

dbt tests run on the staging layer to enforce data quality:
- `not_null` on `trade_id`, `symbol`, `price`, `quantity`, `timestamp`
- `accepted_values` on `symbol`, `exchange`, `action`, `trader_type`
- `unique` on mart dimension columns

<br>

## Execution

### 1. Start the Producer (GCP VM)

SSH into your GCP VM and run:
```bash
cd kafka-producer
python3 producer.py
```

### 2. Deploy the Dataflow Job (Cloud Shell)

```bash
python3 dataflow_pipeline.py \
  --runner=DataflowRunner \
  --project=your_gcp_project \
  --region=your_region \
  --temp_location=gs://your_bucket/temp
```

### 3. Run dbt Transformations (local)

```bash
cd dbt_orders
dbt run
dbt test
dbt docs generate
dbt docs serve
```

<br>

## Error Handling and Implementation

Rather than silently dropping bad messages, the pipeline routes invalid records to a separate `orders-dlq` Kafka topic with a rejection reason attached. Three failure cases are handled:

- **Invalid JSON** — Unparseable messages that cannot be deserialised
- **Missing or null required fields** — Messages lacking `trade_id`, `symbol`, `price`, `quantity`, or `timestamp`
- **Invalid business logic** — Records that fail domain rules, such as a negative price

<br>


## Project Structure


```
kafka-pipeline/
├── producer.py              # Fetches live quotes from Alpha Vantage, publishes to Confluent
├── consumer.py              # Local development version of the stream processor
├── dataflow_pipeline.py     # Production stream processor — deploys to Google Dataflow
├── docker-compose.yml       # Local Kafka setup (development only)
├── .gitignore               # Excludes .env, gcp-key.json, data/ and dbt target/
├── README.md
├── dbt_orders/
│   ├── dbt_project.yml      # dbt project configuration
│   ├── models/
│   │   ├── staging/
│   │   │   ├── stg_stocks.sql       # Cleans and enriches raw trades
│   │   │   ├── schema.yml           # Column descriptions and data quality tests
│   │   │   └── sources.yml          # Points dbt at the BigQuery external table
│   │   └── marts/
│   │       ├── volume_by_symbol.sql    # Aggregates trading volume per stock symbol
│   │       ├── trades_by_exchange.sql  # Aggregates trade activity per exchange
│   │       ├── dlq_summary.sql         # Pipeline health check mart
│   │       └── schema.yml              # Mart column descriptions and tests
└── screenshots/
    ├── confluent_messages.png
    ├── looker_dashboard.png
    ├── bigquery_results.png
    ├── gcs_output.png
    ├── dbt_lineage.png
    └── dataflow_graph.png
```

<br>

## Evaluation

The pipeline was validated end to end across the full data flow:
- API ingest through Kafka
- Dataflow processing 
- BigQuery loading
- dbt transformations

### Dataflow Pipeline Graph
![Dataflow Graph](screenshots/dataflow_graph.png)
*All five pipeline steps running on Google Dataflow — ReadFromKafka → ParseMessages → FilterInvalid → FormatJSON → WriteToGCS*

### Confluent Cloud Messages
![Confluent Messages](screenshots/confluent_messages.png)
*Live trade events flowing through the orders topic real Alpha Vantage stock data visible including AAPL, GOOGL, AMZN and intentionally malformed messages*

### GCS Output
![GCS Output](screenshots/gcs_output.png)
*JSON trade files written to the dataflow-output/ folder in GCS by the Dataflow job*

### BigQuery Results
![BigQuery Results](screenshots/bigquery_results.png)
*how the data looks in bigQuery*

### dbt Lineage Graph
![dbt Lineage](screenshots/dbt_lineage.png)
*Full transformation lineage, kafka_orders.orders (source) → stg_stocks → volume_by_symbol / trades_by_exchange / dlq_summary*

### Looker Studio Dashboard
![Looker Dashboard](screenshots/looker_dashboard.png)
*Live trading dashboard showing total volume by symbol (bar chart), trade distribution across symbols (pie chart) and trade count by exchange (bar chart). Data sourced directly from BigQuery dbt mart models.*

<br>

## Future Work

Given more time or a move to production, the following improvements would be prioritised:

- Replace the Alpha Vantage polling approach with a WebSocket feed for true real-time data rather than fetching 
every 15 seconds
- Schedule and monitor dbt runs automatically using i.e. Cloud Composer rather than triggering manually
- Extend the existing DLQ validation into a formal transformation layer with field standardisation, type casting 
and deduplication before data lands in GCS
- Adding Dataflow metrics alerts and BigQuery data freshness checks so pipeline failures don't go unnoticed
- Expanded symbol coverage

<br>

## Conclusion

This project demonstrates a streaming data pipeline. Starting from a local Kafka setup in Docker, the pipeline was progressively migrated to a fully managed cloud architecture which includes real time processing on Dataflow, data quality enforcement via dbt tests, and visual analytics in Looker Studio.