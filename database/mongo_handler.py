import json
import logging
from datetime import datetime
from pymongo import MongoClient
from pymongo.errors import ConnectionFailure, ServerSelectionTimeoutError
from config.mongo_config import MONGO_CONFIG

logger = logging.getLogger(__name__)

class MongoHandler:
    def __init__(self):
        try:
            self.client = MongoClient(
                MONGO_CONFIG['uri'],
                maxPoolSize=MONGO_CONFIG['max_pool_size'],
                minPoolSize=MONGO_CONFIG['min_pool_size'],
                serverSelectionTimeoutMS=5000
            )
            
            self.client.admin.command('ping')
            logger.info(f"MongoDB connection established on port 27019")
            
            self.db = self.client[MONGO_CONFIG['database']]
            self.collection = self.db[MONGO_CONFIG['collection']]
            
            self.create_indexes()
            
        except (ConnectionFailure, ServerSelectionTimeoutError) as e:
            logger.error(f"Error connecting to MongoDB on port 27019: {e}")
            raise
    
    def create_indexes(self):
        """Create indexes for query optimization"""
        try:
            self.collection.create_index("timestamp")
            
            self.collection.create_index("topic")
            
            self.collection.create_index([("timestamp", -1), ("topic", 1)])
            
            logger.info("Indexes created successfully")
        except Exception as e:
            logger.error(f"Error creating indexes: {e}")
    
    def save_message(self, message, topic=None):
        """Save message to MongoDB"""
        document = {
            'message': message,
            'timestamp': datetime.now(),
            'processed_at': datetime.now(),
            'topic': topic
        }
        
        try:
            result = self.collection.insert_one(document)
            logger.info(f"Message saved to MongoDB with ID: {result.inserted_id}")
            return result.inserted_id
        except Exception as e:
            logger.error(f"Error saving to MongoDB: {e}")
            raise
    
    def get_messages(self, limit=10, skip=0):
        """Get recent messages"""
        try:
            return list(self.collection.find().sort('timestamp', -1).skip(skip).limit(limit))
        except Exception as e:
            logger.error(f"Error getting messages: {e}")
            return []
    
    def get_message_count(self):
        """Get total message count"""
        try:
            return self.collection.count_documents({})
        except Exception as e:
            logger.error(f"Error counting messages: {e}")
            return 0
    
    
    def close_connection(self):
        """Close MongoDB connection"""
        try:
            self.client.close()
            logger.info("MongoDB connection closed")
        except Exception as e:
            logger.error(f"Error closing connection: {e}")