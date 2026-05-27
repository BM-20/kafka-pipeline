# importing Apache Beam SDK used for defining the pipeline
import apache_beam as beam
from apache_beam.options.pipeline_options import PipelineOptions, StandardOptions
from apache_beam.io.kafka import ReadFromKafka
import json
import logging
import os
from dotenv import load_dotenv
from datetime import datetime

# Load Confluent credentials from .env
load_dotenv()
# GCP service account key for authenticating with GCS and Dataflow
os.environ['GOOGLE_APPLICATION_CREDENTIALS'] = '/Users/michaelbello/kafka-pipeline/gcp-key.json'

# Confluent Cloud connection details
BOOTSTRAP = os.getenv('CONFLUENT_BOOTSTRAP')
CONFLUENT_KEY = os.getenv('CONFLUENT_API_KEY')
CONFLUENT_SECRET = os.getenv('CONFLUENT_API_SECRET')

# GCP project and infrastructure configurations
PROJECT = 'kafka-pipeline-496914'
BUCKET = 'kafka-orders-bm'
REGION = 'europe-west2'

def parse_message(element):
    """Parse and validate Kafka message"""
    try:
        key, value = element
        message = value.decode('utf-8')
        order = json.loads(message)

        required = ['trade_id', 'symbol', 'price', 'quantity',
                   'action', 'exchange', 'trader_type', 'volume',
                   'change_pct', 'timestamp']

        for field in required:
            if field not in order or order[field] is None:
                return None
        if order['price'] <= 0 or order['quantity'] <= 0:
            return None

        # Enrich the trade with calculated fields before writing to GCS
        order['trade_value'] = round(order['price'] * order['quantity'], 2)
        order['is_sell'] = order['action'] == 'sell'
        return order

    except Exception as e:
        logging.warning(f"Failed to parse message: {e}")
        return None

def format_for_gcs(record):
    """Format record as JSON string for GCS"""
    return json.dumps(record)

class FilterNone(beam.DoFn):
    def process(self, element):
        if element is not None:
            yield element

# Defines and deploys the Dataflow streaming pipeline
def run():
    options = PipelineOptions()
    options.view_as(StandardOptions).streaming = True

    from apache_beam.options.pipeline_options import GoogleCloudOptions, WorkerOptions
    # GCP infrastructure options where the job runs and stores temp files
    gcloud = options.view_as(GoogleCloudOptions)
    gcloud.project = PROJECT
    gcloud.region = REGION
    gcloud.temp_location = f'gs://{BUCKET}/dataflow-temp'
    gcloud.staging_location = f'gs://{BUCKET}/dataflow-staging'
    gcloud.job_name = 'kafka-trading-pipeline'
    options.view_as(StandardOptions).runner = 'DataflowRunner'
    worker = options.view_as(WorkerOptions)
    #Single worker to stay within GCP free tier quota limits
    worker.num_workers = 1
    worker.max_num_workers = 1
    worker.machine_type = 'n1-standard-1'

    kafka_config = {
        'bootstrap.servers': BOOTSTRAP,
        'security.protocol': 'SASL_SSL',
        'sasl.mechanism': 'PLAIN',
        'sasl.jaas.config': f'org.apache.kafka.common.security.plain.PlainLoginModule required username="{CONFLUENT_KEY}" password="{CONFLUENT_SECRET}";',
    }


    with beam.Pipeline(options=options) as p:
        trades = (
            p
            | 'ReadFromKafka' >> ReadFromKafka(
                consumer_config=kafka_config,
                topics=['orders'],
                with_metadata=False
            )
            | 'ParseMessages' >> beam.Map(parse_message)
            | 'FilterInvalid' >> beam.ParDo(FilterNone())
            | 'FormatJSON' >> beam.Map(format_for_gcs)
            | 'WriteToGCS' >> beam.io.WriteToText(
                f'gs://{BUCKET}/dataflow-output/trades',
                file_name_suffix='.json',
                shard_name_template='-SS-of-NN',
                triggering_frequency=60  # flush to GCS every 60 seconds
            )
        )

if __name__ == '__main__':
    logging.getLogger().setLevel(logging.INFO)
    run()