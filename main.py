import logging
import os
import sys
from dotenv import load_dotenv
from consumers.message_consumer import MessageConsumer

def setup_logging():
    """Setup logging configuration"""
    log_level = os.getenv('LOG_LEVEL', 'INFO')
    
    logging.basicConfig(
        level=getattr(logging, log_level),
        format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
        handlers=[
            logging.StreamHandler(),
            logging.FileHandler('consumer.log')
        ]
    )

def main():
    """Main function"""
    load_dotenv()
    setup_logging()
    
    logger = logging.getLogger(__name__)
    logger.info("Starting Kafka consumer with MongoDB on port 27019")
    
    try:
        consumer = MessageConsumer()
        
        consumer.consume_messages()
        
    except KeyboardInterrupt:
        logger.info("Shutting down...")
    except Exception as e:
        logger.error("Error: %s", e)
        sys.exit(1)

if __name__ == "__main__":
    main()