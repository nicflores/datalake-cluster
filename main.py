import os
import logging
from typing import Optional
import duckdb
from azure.identity import DefaultAzureCredential, ManagedIdentityCredential
from azure.eventhub import EventHubConsumerClient
from kafka import KafkaConsumer
import json
import threading
from dataclasses import dataclass
from auth_helper import AzureAuthHelper, create_duckdb_postgres_connection_string, health_check
import time
from datetime import datetime
from http.server import HTTPServer, BaseHTTPRequestHandler
import urllib.parse

# Configure logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

@dataclass
class Config:
    """Application configuration based on run mode"""
    # Required fields (no defaults)
    run_mode: str
    postgres_host: str
    postgres_database: str
    postgres_user: str
    data_path: str
    
    # Optional fields (with defaults)
    postgres_password: Optional[str] = None
    eventhub_connection_string: Optional[str] = None
    eventhub_consumer_group: str = "$Default"
    kafka_bootstrap_servers: str = "ducklake-kafka:9092"
    kafka_topic: str = "data-events"
    storage_account_name: Optional[str] = None
    managed_identity_client_id: Optional[str] = None

def get_config() -> Config:
    """Load configuration based on RUN_MODE environment variable"""
    run_mode = os.getenv("RUN_MODE", "local")
    
    if run_mode == "cloud":
        return Config(
            run_mode=run_mode,
            postgres_host=os.getenv("POSTGRES_HOST", "your-postgres-server.postgres.database.azure.com"),
            postgres_database=os.getenv("POSTGRES_DATABASE", "ducklake_catalog"),
            postgres_user=os.getenv("POSTGRES_USER", "your_user"),
            data_path=f"az://{os.getenv('STORAGE_ACCOUNT_NAME')}/ducklake-data/",
            eventhub_connection_string=os.getenv("EVENTHUB_CONNECTION_STRING"),
            storage_account_name=os.getenv("STORAGE_ACCOUNT_NAME"),
            managed_identity_client_id=os.getenv("MANAGED_IDENTITY_CLIENT_ID")
        )
    else:  # local mode
        return Config(
            run_mode=run_mode,
            postgres_host="ducklake-postgres",
            postgres_database="ducklake_catalog", 
            postgres_user="postgres",
            postgres_password="postgres",
            data_path="./data/ducklake-data/",
            kafka_bootstrap_servers="ducklake-kafka:9092",
            kafka_topic="data-events"
        )

class DuckLakeManager:
    """Manages DuckDB/DuckLake connections and operations"""
    
    def __init__(self, config: Config):
        self.config = config
        self.connection = None
        self.auth_helper = None
        
    def setup_connection(self):
        """Initialize DuckDB connection with proper authentication"""
        logger.info(f"Setting up DuckDB connection for {self.config.run_mode} mode")
        
        # Create DuckDB connection
        self.connection = duckdb.connect()
        
        # Install required extensions
        self.connection.install_extension("ducklake")
        self.connection.install_extension("postgres")
        
        if self.config.run_mode == "cloud":
            self.connection.install_extension("azure")
            self.auth_helper = AzureAuthHelper(client_id=self.config.managed_identity_client_id)
            
            # Wait for managed identity to be available
            if not self.auth_helper.wait_for_managed_identity():
                raise Exception("Managed identity not available")
                
            self._setup_cloud_authentication()
        
        self._attach_ducklake()
        
    def _setup_cloud_authentication(self):
        """Setup Azure authentication using managed identity"""
        logger.info("Setting up Azure managed identity authentication")
        
        # Create Azure secret using credential chain (managed identity)
        azure_secret_sql = f"""
        CREATE SECRET azure_managed_identity (
            TYPE azure,
            PROVIDER credential_chain,
            CHAIN 'managed_identity',
            ACCOUNT_NAME '{self.config.storage_account_name}'
        );
        """
        self.connection.sql(azure_secret_sql)
        logger.info("Azure managed identity authentication configured")
        
    def _attach_ducklake(self):
        """Attach DuckLake with appropriate backend"""
        if self.config.run_mode == "cloud":
            # Use Azure PostgreSQL with managed identity authentication
            postgres_conn_string = create_duckdb_postgres_connection_string(
                host=self.config.postgres_host,
                database=self.config.postgres_database,
                user=self.config.postgres_user,
                client_id=self.config.managed_identity_client_id
            )
            
            attach_sql = f"""
            ATTACH 'ducklake:postgres:{postgres_conn_string}' AS my_ducklake 
            (DATA_PATH '{self.config.data_path}');
            """
        else:
            # Use local PostgreSQL
            postgres_conn_string = (
                f"dbname={self.config.postgres_database} "
                f"host={self.config.postgres_host} "
                f"user={self.config.postgres_user} "
                f"password={self.config.postgres_password}"
            )
            
            attach_sql = f"""
            ATTACH 'ducklake:postgres:{postgres_conn_string}' AS my_ducklake 
            (DATA_PATH '{self.config.data_path}');
            """
            
        # Retry attachment with backoff for cloud mode
        max_retries = 5 if self.config.run_mode == "cloud" else 1
        for attempt in range(max_retries):
            try:
                self.connection.sql(attach_sql)
                self.connection.sql("USE my_ducklake;")
                logger.info(f"DuckLake attached with data path: {self.config.data_path}")
                break
            except Exception as e:
                if attempt < max_retries - 1:
                    delay = 5 * (2 ** attempt)  # Exponential backoff
                    logger.warning(f"DuckLake attachment attempt {attempt + 1} failed: {e}")
                    logger.info(f"Retrying in {delay} seconds...")
                    time.sleep(delay)
                else:
                    logger.error(f"Failed to attach DuckLake after {max_retries} attempts: {e}")
                    raise
        
    def create_tables(self):
        """Create initial DuckLake tables"""
        logger.info("Creating DuckLake tables")
        
        # Example table for event data
        # Note: DuckDB doesn't support CURRENT_TIMESTAMP as default, so we'll handle timestamps in the insert
        create_table_sql = """
        CREATE TABLE IF NOT EXISTS event_data (
            event_id VARCHAR,
            timestamp TIMESTAMP,
            event_type VARCHAR,
            payload JSON,
            processed_at TIMESTAMP
        );
        """
        
        self.connection.sql(create_table_sql)
        logger.info("Tables created successfully")
        
    def insert_event_data(self, events: list):
        """Insert event data into DuckLake"""
        if not events:
            return
            
        # Prepare data for insertion
        values = []
        current_time = datetime.now().isoformat()
        for event in events:
            values.append((
                event.get('event_id'),
                event.get('timestamp'),
                event.get('event_type'),
                json.dumps(event.get('payload', {})),
                current_time  # Set processed_at manually
            ))
        
        # Use parameterized query for safety
        insert_sql = """
        INSERT INTO event_data (event_id, timestamp, event_type, payload, processed_at)
        VALUES (?, ?, ?, ?, ?)
        """
        
        self.connection.executemany(insert_sql, values)
        logger.info(f"Inserted {len(events)} events into DuckLake")

class EventProcessor:
    """Handles event processing from EventHub or Kafka"""
    
    def __init__(self, config: Config, ducklake_manager: DuckLakeManager):
        self.config = config
        self.ducklake_manager = ducklake_manager
        self.running = False
        
    def start_processing(self):
        """Start event processing based on run mode"""
        self.running = True
        
        if self.config.run_mode == "cloud":
            self._process_eventhub_events()
        else:
            self._process_kafka_events()
            
    def stop_processing(self):
        """Stop event processing"""
        self.running = False
        
    def _process_eventhub_events(self):
        """Process events from Azure Event Hub using managed identity"""
        logger.info("Starting EventHub event processing")
        
        # Use managed identity for EventHub authentication
        credential = ManagedIdentityCredential(
            client_id=self.config.managed_identity_client_id
        ) if self.config.managed_identity_client_id else ManagedIdentityCredential()
        
        client = EventHubConsumerClient.from_connection_string(
            self.config.eventhub_connection_string,
            consumer_group=self.config.eventhub_consumer_group,
            credential=credential
        )
        
        def on_event_batch(partition_context, event_batch):
            """Process a batch of events"""
            events = []
            for event in event_batch:
                try:
                    event_data = json.loads(event.body_as_str())
                    events.append(event_data)
                except json.JSONDecodeError as e:
                    logger.error(f"Failed to parse event: {e}")
                    
            if events:
                self.ducklake_manager.insert_event_data(events)
                
            # Update checkpoint
            partition_context.update_checkpoint()
            
        def on_error(partition_context, error):
            """Handle errors"""
            logger.error(f"EventHub error: {error}")
            
        try:
            with client:
                client.receive_batch(
                    on_event_batch=on_event_batch,
                    on_error=on_error,
                    max_batch_size=100,
                    max_wait_time=30
                )
        except Exception as e:
            logger.error(f"EventHub processing error: {e}")
            
    def _process_kafka_events(self):
        """Process events from local Kafka"""
        logger.info("Starting Kafka event processing")
        
        consumer = KafkaConsumer(
            self.config.kafka_topic,
            bootstrap_servers=[self.config.kafka_bootstrap_servers],
            auto_offset_reset='latest',
            value_deserializer=lambda x: json.loads(x.decode('utf-8')),
            consumer_timeout_ms=1000
        )
        
        events_batch = []
        batch_size = 100
        
        try:
            while self.running:
                message_pack = consumer.poll(timeout_ms=1000)
                
                for topic_partition, messages in message_pack.items():
                    for message in messages:
                        events_batch.append(message.value)
                        
                        if len(events_batch) >= batch_size:
                            self.ducklake_manager.insert_event_data(events_batch)
                            events_batch = []
                            
                # Process remaining events
                if events_batch:
                    self.ducklake_manager.insert_event_data(events_batch)
                    events_batch = []
                    
        except Exception as e:
            logger.error(f"Kafka processing error: {e}")
        finally:
            consumer.close()

class HealthHandler(BaseHTTPRequestHandler):
    """HTTP handler for health checks"""
    
    def do_GET(self):
        if self.path == '/health':
            try:
                health_status = health_check()
                status_code = 200 if health_status["status"] == "healthy" else 503
                
                self.send_response(status_code)
                self.send_header('Content-type', 'application/json')
                self.end_headers()
                self.wfile.write(json.dumps(health_status).encode())
            except Exception as e:
                self.send_response(500)
                self.send_header('Content-type', 'application/json')
                self.end_headers()
                error_response = {"status": "error", "message": str(e)}
                self.wfile.write(json.dumps(error_response).encode())
        else:
            self.send_response(404)
            self.end_headers()
    
    def log_message(self, format, *args):
        # Suppress default HTTP logging
        pass

class Application:
    """Main application class"""
    
    def __init__(self):
        self.config = get_config()
        self.ducklake_manager = DuckLakeManager(self.config)
        self.event_processor = None
        self.health_server = None
        
    def initialize(self):
        """Initialize the application"""
        logger.info(f"Initializing application in {self.config.run_mode} mode")
        
        # Setup DuckDB/DuckLake
        self.ducklake_manager.setup_connection()
        self.ducklake_manager.create_tables()
        
        # Initialize event processor
        self.event_processor = EventProcessor(self.config, self.ducklake_manager)
        
        # Start health check server for cloud mode
        if self.config.run_mode == "cloud":
            self._start_health_server()
        
        logger.info("Application initialized successfully")
    
    def _start_health_server(self):
        """Start health check HTTP server"""
        try:
            self.health_server = HTTPServer(('0.0.0.0', 8000), HealthHandler)
            health_thread = threading.Thread(target=self.health_server.serve_forever)
            health_thread.daemon = True
            health_thread.start()
            logger.info("Health check server started on port 8000")
        except Exception as e:
            logger.error(f"Failed to start health server: {e}")
        
    def run(self):
        """Run the application"""
        logger.info("Starting application")
        
        try:
            # Start event processing in a separate thread
            processing_thread = threading.Thread(
                target=self.event_processor.start_processing
            )
            processing_thread.daemon = True
            processing_thread.start()
            
            # Keep the main thread alive
            processing_thread.join()
            
        except KeyboardInterrupt:
            logger.info("Shutting down application")
            self.event_processor.stop_processing()
            if self.health_server:
                self.health_server.shutdown()
        except Exception as e:
            logger.error(f"Application error: {e}")
            raise

def main():
    """Application entry point"""
    app = Application()
    app.initialize()
    app.run()

if __name__ == "__main__":
    main()
