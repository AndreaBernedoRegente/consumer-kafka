import os
from dotenv import load_dotenv

load_dotenv()

KAFKA_CONFIG = {
    'bootstrap_servers': os.getenv('KAFKA_BROKERS', 'kafka:9092'),
    'topic': os.getenv('KAFKA_TOPIC', 'messages'),
    'group_id': os.getenv('KAFKA_GROUP_ID', 'message-consumer-group'),
    'auto_offset_reset': 'earliest',
    'enable_auto_commit': True,
    'auto_commit_interval_ms': 1000,

    'metadata_max_age_ms': 300000,
    'reconnect_backoff_ms': 50,
    'reconnect_backoff_max_ms': 1000,

    'security_protocol': 'PLAINTEXT',
    'client_id': 'python-consumer',
    'request_timeout_ms': 30000,
    'session_timeout_ms': 30000,
    'heartbeat_interval_ms': 3000
}