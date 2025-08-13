#!/usr/bin/env python3
"""
Test script for DuckLake application
Run this to validate your local setup
"""

import json
import time
import uuid
from datetime import datetime
from kafka import KafkaProducer
import logging
import duckdb

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

def test_kafka_producer():
    """Test sending events to Kafka"""
    logger.info("Testing Kafka producer...")
    
    producer = KafkaProducer(
        bootstrap_servers=['ducklake-kafka:9092'],  # Use container name
        value_serializer=lambda x: json.dumps(x).encode('utf-8')
    )
    
    # Send test events
    test_events = []
    for i in range(10):
        event = {
            'event_id': str(uuid.uuid4()),
            'timestamp': datetime.now().isoformat(),
            'event_type': 'test_event',
            'payload': {
                'user_id': f'user_{i}',
                'action': 'test_action',
                'value': i * 10
            }
        }
        test_events.append(event)
        
        producer.send('data-events', value=event)
        logger.info(f"Sent event {i+1}: {event['event_id']}")
        time.sleep(1)
    
    producer.flush()
    producer.close()
    logger.info("Kafka producer test completed")
    return test_events

def test_duckdb_connection():
    """Test DuckDB connection and basic operations"""
    logger.info("Testing DuckDB connection...")
    
    # Test basic DuckDB functionality
    con = duckdb.connect()
    
    # Test installing extensions
    try:
        con.install_extension("postgres")
        con.install_extension("ducklake")
        logger.info("Extensions installed successfully")
    except Exception as e:
        logger.error(f"Failed to install extensions: {e}")
        return False
    
    # Test basic SQL
    result = con.sql("SELECT 'DuckDB connection successful' as status").fetchone()
    logger.info(f"DuckDB test result: {result}")
    
    con.close()
    return True

def test_postgres_connection():
    """Test PostgreSQL connection"""
    import psycopg2
    
    logger.info("Testing PostgreSQL connection...")
    
    try:
        conn = psycopg2.connect(
            host="ducklake-postgres",  # Use container name
            database="ducklake_catalog",
            user="postgres",
            password="postgres"
        )
        
        cursor = conn.cursor()
        cursor.execute("SELECT 'PostgreSQL connection successful' as status")
        result = cursor.fetchone()
        logger.info(f"PostgreSQL test result: {result}")
        
        cursor.close()
        conn.close()
        return True
        
    except Exception as e:
        logger.error(f"PostgreSQL connection failed: {e}")
        return False

def test_ducklake_query():
    """Test querying DuckLake data"""
    logger.info("Testing DuckLake queries...")
    
    try:
        # Give the application some time to process the events
        logger.info("Waiting 15 seconds for events to be processed...")
        time.sleep(15)
        
        # Connect to DuckDB and attach DuckLake
        con = duckdb.connect()
        con.install_extension("postgres")
        con.install_extension("ducklake")
        
        # Attach DuckLake (same configuration as the application)
        postgres_conn_string = (
            "dbname=ducklake_catalog "
            "host=ducklake-postgres "  # Use container name
            "user=postgres "
            "password=postgres"
        )
        
        attach_sql = f"""
        ATTACH 'ducklake:postgres:{postgres_conn_string}' AS my_ducklake 
        (DATA_PATH './data/ducklake-data/');
        """
        
        con.sql(attach_sql)
        con.sql("USE my_ducklake;")
        
        logger.info("DuckLake attached successfully")
        
        # Query the event_data table
        logger.info("Querying event_data table...")
        
        # Check if table exists
        tables_result = con.sql("SHOW TABLES").fetchall()
        logger.info(f"Available tables: {tables_result}")
        
        if tables_result:
            # Count total events
            count_result = con.sql("SELECT COUNT(*) as total_events FROM event_data").fetchone()
            logger.info(f"Total events in DuckLake: {count_result[0]}")
            
            # Get recent events
            recent_events = con.sql("""
                SELECT event_id, event_type, timestamp, processed_at 
                FROM event_data 
                ORDER BY processed_at DESC 
                LIMIT 5
            """).fetchall()
            
            logger.info("Recent events:")
            for event in recent_events:
                logger.info(f"  {event}")
            
            # Query by event type
            test_events = con.sql("""
                SELECT event_type, COUNT(*) as count 
                FROM event_data 
                WHERE event_type = 'test_event'
                GROUP BY event_type
            """).fetchall()
            
            logger.info(f"Test events count: {test_events}")
            
            # Query payload data (JSON)
            payload_data = con.sql("""
                SELECT 
                    event_id,
                    JSON_EXTRACT_STRING(payload, '$.user_id') as user_id,
                    JSON_EXTRACT_STRING(payload, '$.action') as action,
                    JSON_EXTRACT_STRING(payload, '$.value') as value
                FROM event_data 
                WHERE event_type = 'test_event'
                LIMIT 3
            """).fetchall()
            
            logger.info("Payload data samples:")
            for row in payload_data:
                logger.info(f"  Event: {row[0]}, User: {row[1]}, Action: {row[2]}, Value: {row[3]}")
            
            return len(recent_events) > 0
        else:
            logger.warning("No tables found in DuckLake")
            return False
            
    except Exception as e:
        logger.error(f"DuckLake query test failed: {e}")
        return False
    finally:
        try:
            con.close()
        except:
            pass

def test_ducklake_advanced_features():
    """Test DuckLake advanced features like time travel and snapshots"""
    logger.info("Testing DuckLake advanced features...")
    
    try:
        con = duckdb.connect()
        con.install_extension("postgres")
        con.install_extension("ducklake")
        
        # Attach DuckLake
        postgres_conn_string = (
            "dbname=ducklake_catalog "
            "host=ducklake-postgres "  # Use container name
            "user=postgres "
            "password=postgres"
        )
        
        attach_sql = f"""
        ATTACH 'ducklake:postgres:{postgres_conn_string}' AS my_ducklake 
        (DATA_PATH './data/ducklake-data/');
        """
        
        con.sql(attach_sql)
        con.sql("USE my_ducklake;")
        
        # Check snapshots
        logger.info("Checking DuckLake snapshots...")
        snapshots = con.sql("SELECT * FROM ducklake_snapshots('my_ducklake')").fetchall()
        logger.info(f"Available snapshots: {len(snapshots)}")
        for snapshot in snapshots:
            logger.info(f"  Snapshot: {snapshot}")
        
        # Check table info
        logger.info("Checking table information...")
        table_info = con.sql("SELECT * FROM ducklake_table_info('my_ducklake')").fetchall()
        logger.info(f"Table info: {table_info}")
        
        return True
        
    except Exception as e:
        logger.error(f"DuckLake advanced features test failed: {e}")
        return False
    finally:
        try:
            con.close()
        except:
            pass

def interactive_query_session():
    """Start an interactive query session"""
    logger.info("Starting interactive DuckLake query session...")
    logger.info("You can now run SQL queries against the DuckLake data")
    
    try:
        con = duckdb.connect()
        con.install_extension("postgres")
        con.install_extension("ducklake")
        
        # Attach DuckLake
        postgres_conn_string = (
            "dbname=ducklake_catalog "
            "host=ducklake-postgres "  # Use container name
            "user=postgres "
            "password=postgres"
        )
        
        attach_sql = f"""
        ATTACH 'ducklake:postgres:{postgres_conn_string}' AS my_ducklake 
        (DATA_PATH './data/ducklake-data/');
        """
        
        con.sql(attach_sql)
        con.sql("USE my_ducklake;")
        
        print("\n" + "="*60)
        print("DuckLake Interactive Query Session")
        print("="*60)
        print("Available commands:")
        print("  SHOW TABLES                    - List all tables")
        print("  SELECT * FROM event_data LIMIT 5  - Show recent events")
        print("  SELECT COUNT(*) FROM event_data    - Count total events")
        print("  exit                           - Exit session")
        print("="*60)
        
        while True:
            try:
                query = input("\nDuckLake> ").strip()
                
                if query.lower() in ['exit', 'quit']:
                    break
                
                if not query:
                    continue
                
                result = con.sql(query).fetchall()
                
                if result:
                    for row in result:
                        print(row)
                else:
                    print("Query executed successfully (no results)")
                    
            except KeyboardInterrupt:
                print("\nExiting...")
                break
            except Exception as e:
                print(f"Error: {e}")
        
    except Exception as e:
        logger.error(f"Interactive session failed: {e}")
    finally:
        try:
            con.close()
        except:
            pass

def main():
    """Run all tests"""
    import sys
    
    logger.info("Starting local development tests...")
    
    # Check if we should run interactive mode
    if len(sys.argv) > 1 and sys.argv[1] == '--interactive':
        interactive_query_session()
        return
    
    if len(sys.argv) > 1 and sys.argv[1] == '--query-only':
        # Only run query tests
        tests = [
            ("DuckLake Query", test_ducklake_query),
            ("DuckLake Advanced Features", test_ducklake_advanced_features),
        ]
    else:
        logger.info("Running all tests...")
        # Run all tests
        tests = [
            ("DuckDB Connection", test_duckdb_connection),
            ("PostgreSQL Connection", test_postgres_connection),
            ("Kafka Producer", test_kafka_producer),
            ("DuckLake Query", test_ducklake_query),
            ("DuckLake Advanced Features", test_ducklake_advanced_features),
        ]
    
    results = {}
    
    for test_name, test_func in tests:
        try:
            logger.info(f"Running {test_name} test...")
            result = test_func()
            results[test_name] = result if result is not None else True
            logger.info(f"{test_name} test: {'PASSED' if results[test_name] else 'FAILED'}")
        except Exception as e:
            logger.error(f"{test_name} test failed with exception: {e}")
            results[test_name] = False
    
    # Summary
    logger.info("\n" + "="*50)
    logger.info("TEST SUMMARY")
    logger.info("="*50)
    
    for test_name, result in results.items():
        status = "PASSED" if result else "FAILED"
        logger.info(f"{test_name}: {status}")
    
    all_passed = all(results.values())
    logger.info(f"\nOverall: {'ALL TESTS PASSED' if all_passed else 'SOME TESTS FAILED'}")
    
    if all_passed:
        logger.info("\n" + "="*50)
        logger.info("🎉 SUCCESS! Your DuckLake application is working!")
        logger.info("="*50)
        logger.info("Next steps:")
        logger.info("1. Run 'python test_local.py --interactive' for interactive queries")
        logger.info("2. Check the application logs: 'make logs'")
        logger.info("3. View data in the DuckLake tables")
    
    return all_passed

if __name__ == "__main__":
    success = main()
    exit(0 if success else 1)
