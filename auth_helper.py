"""
Azure Authentication Helper for DuckLake Application
Handles managed identity authentication for PostgreSQL and other Azure services
"""

import os
import logging
import time
from typing import Optional
from azure.identity import DefaultAzureCredential, ManagedIdentityCredential
from azure.core.exceptions import ClientAuthenticationError
import psycopg2
import requests

logger = logging.getLogger(__name__)

class AzureAuthHelper:
    """Helper class for Azure authentication with managed identity"""
    
    def __init__(self, client_id: Optional[str] = None):
        """
        Initialize with optional managed identity client ID
        
        Args:
            client_id: User-assigned managed identity client ID
        """
        self.client_id = client_id
        self.credential = None
        self._setup_credential()
        
    def _setup_credential(self):
        """Setup Azure credential based on environment"""
        try:
            if self.client_id:
                # Use user-assigned managed identity
                self.credential = ManagedIdentityCredential(client_id=self.client_id)
                logger.info(f"Using user-assigned managed identity: {self.client_id}")
            else:
                # Use system-assigned managed identity or default credential chain
                self.credential = DefaultAzureCredential()
                logger.info("Using default Azure credential chain")
                
        except Exception as e:
            logger.error(f"Failed to setup Azure credential: {e}")
            raise
            
    def get_postgres_access_token(self) -> str:
        """
        Get access token for PostgreSQL authentication
        
        Returns:
            Access token string
        """
        try:
            # PostgreSQL resource identifier for Azure
            scope = "https://ossrdbms-aad.database.windows.net/.default"
            
            token = self.credential.get_token(scope)
            logger.debug("Successfully obtained PostgreSQL access token")
            return token.token
            
        except ClientAuthenticationError as e:
            logger.error(f"Failed to get PostgreSQL access token: {e}")
            raise
        except Exception as e:
            logger.error(f"Unexpected error getting PostgreSQL token: {e}")
            raise
    
    def get_storage_access_token(self) -> str:
        """
        Get access token for Azure Storage authentication
        
        Returns:
            Access token string
        """
        try:
            # Storage resource identifier for Azure
            scope = "https://storage.azure.com/.default"
            
            token = self.credential.get_token(scope)
            logger.debug("Successfully obtained Storage access token")
            return token.token
            
        except ClientAuthenticationError as e:
            logger.error(f"Failed to get Storage access token: {e}")
            raise
        except Exception as e:
            logger.error(f"Unexpected error getting Storage token: {e}")
            raise
    
    def create_postgres_connection(self, host: str, database: str, user: str, port: int = 5432) -> psycopg2.extensions.connection:
        """
        Create PostgreSQL connection using managed identity
        
        Args:
            host: PostgreSQL server hostname
            database: Database name
            user: PostgreSQL user (should be the managed identity name)
            port: PostgreSQL port (default 5432)
            
        Returns:
            psycopg2 connection object
        """
        try:
            # Get access token for PostgreSQL
            access_token = self.get_postgres_access_token()
            
            # Create connection using access token as password
            conn = psycopg2.connect(
                host=host,
                port=port,
                database=database,
                user=user,
                password=access_token,
                sslmode='require'
            )
            
            logger.info(f"Successfully connected to PostgreSQL: {host}/{database}")
            return conn
            
        except psycopg2.Error as e:
            logger.error(f"PostgreSQL connection error: {e}")
            raise
        except Exception as e:
            logger.error(f"Unexpected error connecting to PostgreSQL: {e}")
            raise
    
    def test_managed_identity(self) -> bool:
        """
        Test if managed identity is working correctly
        
        Returns:
            True if managed identity is working, False otherwise
        """
        try:
            # Try to get a token for a basic Azure service
            scope = "https://management.azure.com/.default"
            token = self.credential.get_token(scope)
            
            if token and token.token:
                logger.info("Managed identity test successful")
                return True
            else:
                logger.error("Managed identity test failed: No token received")
                return False
                
        except Exception as e:
            logger.error(f"Managed identity test failed: {e}")
            return False
    
    def wait_for_managed_identity(self, max_retries: int = 30, retry_delay: int = 10) -> bool:
        """
        Wait for managed identity to become available (useful during container startup)
        
        Args:
            max_retries: Maximum number of retry attempts
            retry_delay: Delay between retries in seconds
            
        Returns:
            True if managed identity becomes available, False if timeout
        """
        logger.info("Waiting for managed identity to become available...")
        
        for attempt in range(max_retries):
            try:
                if self.test_managed_identity():
                    logger.info(f"Managed identity available after {attempt + 1} attempts")
                    return True
                    
            except Exception as e:
                logger.debug(f"Attempt {attempt + 1} failed: {e}")
            
            if attempt < max_retries - 1:
                logger.debug(f"Retrying in {retry_delay} seconds... ({attempt + 1}/{max_retries})")
                time.sleep(retry_delay)
        
        logger.error(f"Managed identity not available after {max_retries} attempts")
        return False

def get_postgres_connection_with_managed_identity(
    host: str, 
    database: str, 
    user: str, 
    client_id: Optional[str] = None,
    max_retries: int = 5,
    retry_delay: int = 5
) -> psycopg2.extensions.connection:
    """
    Convenience function to get PostgreSQL connection with managed identity
    
    Args:
        host: PostgreSQL server hostname
        database: Database name  
        user: PostgreSQL user (managed identity name)
        client_id: Optional user-assigned managed identity client ID
        max_retries: Maximum connection retry attempts
        retry_delay: Delay between retries in seconds
        
    Returns:
        psycopg2 connection object
    """
    auth_helper = AzureAuthHelper(client_id=client_id)
    
    # Wait for managed identity to be available
    if not auth_helper.wait_for_managed_identity():
        raise Exception("Managed identity not available")
    
    # Retry connection with exponential backoff
    for attempt in range(max_retries):
        try:
            return auth_helper.create_postgres_connection(host, database, user)
            
        except Exception as e:
            if attempt < max_retries - 1:
                delay = retry_delay * (2 ** attempt)  # Exponential backoff
                logger.warning(f"Connection attempt {attempt + 1} failed: {e}")
                logger.info(f"Retrying in {delay} seconds...")
                time.sleep(delay)
            else:
                logger.error(f"All connection attempts failed. Last error: {e}")
                raise

def create_duckdb_postgres_connection_string(
    host: str,
    database: str, 
    user: str,
    client_id: Optional[str] = None
) -> str:
    """
    Create PostgreSQL connection string for DuckDB with managed identity
    Note: This is a simplified approach. For production, you might need to 
    handle token refresh more sophisticated way.
    
    Args:
        host: PostgreSQL server hostname
        database: Database name
        user: PostgreSQL user (managed identity name)
        client_id: Optional user-assigned managed identity client ID
        
    Returns:
        Connection string for DuckDB
    """
    auth_helper = AzureAuthHelper(client_id=client_id)
    
    # Get access token
    access_token = auth_helper.get_postgres_access_token()
    
    # Create connection string with token as password
    # Note: In production, you should implement token refresh logic
    conn_string = (
        f"dbname={database} "
        f"host={host} "
        f"user={user} "
        f"password={access_token} "
        f"sslmode=require"
    )
    
    return conn_string

# Health check function for container apps
def health_check() -> dict:
    """
    Health check function for the application
    
    Returns:
        Dictionary with health status
    """
    health_status = {
        "status": "healthy",
        "timestamp": time.time(),
        "checks": {}
    }
    
    try:
        # Test managed identity
        client_id = os.getenv("MANAGED_IDENTITY_CLIENT_ID")
        auth_helper = AzureAuthHelper(client_id=client_id)
        
        health_status["checks"]["managed_identity"] = auth_helper.test_managed_identity()
        
        # Test PostgreSQL connection if configured
        postgres_host = os.getenv("POSTGRES_HOST")
        if postgres_host:
            try:
                postgres_user = os.getenv("POSTGRES_USER", "ducklake_user")
                postgres_db = os.getenv("POSTGRES_DATABASE", "ducklake_catalog")
                
                conn = auth_helper.create_postgres_connection(
                    postgres_host, postgres_db, postgres_user
                )
                conn.close()
                health_status["checks"]["postgresql"] = True
                
            except Exception as e:
                logger.warning(f"PostgreSQL health check failed: {e}")
                health_status["checks"]["postgresql"] = False
                health_status["status"] = "degraded"
        
        # Overall status
        if not all(health_status["checks"].values()):
            health_status["status"] = "unhealthy"
            
    except Exception as e:
        logger.error(f"Health check failed: {e}")
        health_status["status"] = "unhealthy"
        health_status["error"] = str(e)
    
    return health_status

if __name__ == "__main__":
    # Test script
    import sys
    
    logging.basicConfig(level=logging.INFO)
    
    print("Testing Azure Authentication Helper...")
    
    try:
        client_id = os.getenv("MANAGED_IDENTITY_CLIENT_ID")
        auth_helper = AzureAuthHelper(client_id=client_id)
        
        print("Testing managed identity...")
        if auth_helper.test_managed_identity():
            print("✓ Managed identity working")
        else:
            print("✗ Managed identity failed")
            sys.exit(1)
        
        print("Testing PostgreSQL token...")
        postgres_token = auth_helper.get_postgres_access_token()
        if postgres_token:
            print("✓ PostgreSQL token obtained")
        else:
            print("✗ PostgreSQL token failed")
            sys.exit(1)
            
        print("All tests passed!")
        
    except Exception as e:
        print(f"✗ Test failed: {e}")
        sys.exit(1)