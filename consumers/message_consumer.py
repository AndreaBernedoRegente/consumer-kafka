import json
import logging
import signal
import sys
from kafka import KafkaConsumer
from kafka.errors import KafkaError
from config.kafka_config import KAFKA_CONFIG
from database.mongo_handler import MongoHandler

logger = logging.getLogger(__name__)

class MessageConsumer:
    def __init__(self):
        self.consumer = None
        self.mongo_handler = None
        self.running = True

        signal.signal(signal.SIGINT, self.signal_handler)
        signal.signal(signal.SIGTERM, self.signal_handler)
        
        self.initialize_components()
    
    def initialize_components(self):
        """Initialize consumer components"""
        try:
           
            self.consumer = KafkaConsumer(
                KAFKA_CONFIG['topic'],
                bootstrap_servers=KAFKA_CONFIG['bootstrap_servers'],
                group_id=KAFKA_CONFIG['group_id'],
                auto_offset_reset=KAFKA_CONFIG['auto_offset_reset'],
                enable_auto_commit=KAFKA_CONFIG['enable_auto_commit'],
                auto_commit_interval_ms=KAFKA_CONFIG['auto_commit_interval_ms'],
                value_deserializer=lambda m: json.loads(m.decode('utf-8')),
                consumer_timeout_ms=1000
            )
            
            self.mongo_handler = MongoHandler()
            
            logger.info("Components initialized successfully")
            logger.info(f"Connected to MongoDB on port 27019")
            logger.info(f"Connected to Kafka on {KAFKA_CONFIG['bootstrap_servers']}")
            
        except Exception as e:
            logger.error(f"Error initializing components: {e}")
            raise
    
    def signal_handler(self, signum, frame):
        """Signal handler for graceful shutdown"""
        logger.info(f"Received signal {signum}, shutting down consumer...")
        self.running = False
    
    def consume_messages(self):
        """Consume messages from Kafka"""
        logger.info(f"Starting to consume messages from topic: {KAFKA_CONFIG['topic']}")
        
        try:
            while self.running:
                try:
                    messages = self.consumer.poll(timeout_ms=1000)
                    
                    for topic_partition, partition_messages in messages.items():
                        for message in partition_messages:
                            if not self.running:
                                break
                            
                            try:
                                logger.info(f"Received message: {message.value}")
                                
                                self.mongo_handler.save_message(
                                    message.value, 
                                    message.topic
                                )
                                
                            except Exception as e:
                                logger.error(f"Error processing message: {e}")
                                continue
                
                except KafkaError as e:
                    logger.error(f"Kafka error: {e}")
                    continue
                    
        except Exception as e:
            logger.error(f"Error in message consumption: {e}")
        finally:
            self.cleanup()
    
    def cleanup(self):
        """Cleanup resources"""
        try:
            if self.consumer:
                self.consumer.close()
                logger.info("Kafka consumer closed")
            
            if self.mongo_handler:
                self.mongo_handler.close_connection()
                logger.info("MongoDB connection closed")
                
        except Exception as e:
            logger.error(f"Error in cleanup: {e}")