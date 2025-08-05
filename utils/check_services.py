import socket
from pymongo import MongoClient
from kafka import KafkaProducer, KafkaConsumer
import json
import os
from dotenv import load_dotenv

load_dotenv()

def check_all_services():
    """Check all services"""
    
    print("Service Verification:")
    
    # Check Kafka
    print("\n1. Checking Kafka (port 9092):")
    try:
        producer = KafkaProducer(
            bootstrap_servers='localhost:9092',
            value_serializer=lambda v: json.dumps(v).encode('utf-8')
        )
        print("Kafka: CONNECTED")
        producer.close()
    except Exception as e:
        print(f"Kafka: ERROR - {e}")
    
    # Check MongoDB port 27019
    print("\n2. Checking MongoDB (port 27019):")
    try:
        client = MongoClient('mongodb://localhost:27019/', serverSelectionTimeoutMS=2000)
        client.admin.command('ping')
        print("MongoDB port 27019: CONNECTED")
        
        # Check database
        db = client[os.getenv('MONGO_DATABASE', 'kafka_consumer_db')]
        collections = db.list_collection_names()
        print(f"Database: {os.getenv('MONGO_DATABASE')}")
        print(f"Collections: {collections}")
        
        client.close()
    except Exception as e:
        print(f"MongoDB port 27019: ERROR - {e}")
    
    
    print("\nCurrent configuration:")
    print(f"KAFKA_BOOTSTRAP_SERVERS: {os.getenv('KAFKA_BOOTSTRAP_SERVERS')}")
    print(f"KAFKA_TOPIC: {os.getenv('KAFKA_TOPIC')}")
    print(f"MONGO_URI: {os.getenv('MONGO_URI')}")
    print(f"MONGO_DATABASE: {os.getenv('MONGO_DATABASE')}")

if __name__ == "__main__":
    check_all_services()