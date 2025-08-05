import os
from dotenv import load_dotenv

load_dotenv()

MONGO_CONFIG = {
    'uri': os.getenv('MONGO_URI', 'mongodb://localhost:27019/'),
    'database': os.getenv('MONGO_DATABASE', 'kafka_consumer_db'),
    'collection': os.getenv('MONGO_COLLECTION', 'messages'),
    'max_pool_size': 10,
    'min_pool_size': 1
}