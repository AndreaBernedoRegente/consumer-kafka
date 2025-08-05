import sys
import os

# Agregar el directorio raíz al path
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import json
from database.mongo_handler import MongoHandler

def query_recent_messages(limit=10):
    """Query recent messages"""
    mongo = MongoHandler()
    
    try:
        messages = mongo.get_messages(limit=limit)
        
        print(f"\nLast {len(messages)} messages (MongoDB port 27019):")
        
        for msg in messages:
            print(f"ID: {msg['_id']}")
            print(f"Timestamp: {msg['timestamp']}")
            print(f"Topic: {msg.get('topic', 'N/A')}")
            print(f"Message: {json.dumps(msg['message'], indent=2, ensure_ascii=False)}")
    
    finally:
        mongo.close_connection()

def get_statistics():
    """Get message statistics"""
    mongo = MongoHandler()
    
    try:
        total_messages = mongo.get_message_count()
        
        print(f"\nStatistics (MongoDB port 27019):")
        print(f"Total messages: {total_messages}")
    
    finally:
        mongo.close_connection()

if __name__ == "__main__":
    query_recent_messages(5)
    get_statistics()