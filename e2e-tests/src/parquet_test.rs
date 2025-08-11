use anyhow::Result;
use arrow::array::{Int32Array, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use parquet::arrow::ArrowWriter;
use duckdb::{Connection, params};
use std::sync::Arc;
use tracing::info;
use crate::{E2ETestHarness, TestConfig};

/// Generate mock parquet data
fn generate_parquet_data(num_records: usize) -> Result<Vec<u8>> {
    // Define schema
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("name", DataType::Utf8, false),
        Field::new("value", DataType::Int32, false),
    ]));

    // Generate data
    let id_array = Int32Array::from_iter_values(0..num_records as i32);
    let name_array = StringArray::from_iter_values(
        (0..num_records).map(|i| format!("item_{}", i))
    );
    let value_array = Int32Array::from_iter_values(
        (0..num_records).map(|i| (i * 10) as i32)
    );

    // Create record batch
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(id_array),
            Arc::new(name_array),
            Arc::new(value_array),
        ],
    )?;

    // Write to parquet
    let mut buffer = Vec::new();
    let mut writer = ArrowWriter::try_new(&mut buffer, schema, None)?;
    writer.write(&batch)?;
    writer.close()?;

    Ok(buffer)
}

/// Test writing parquet files and querying with DuckDB
pub async fn test_parquet_duckdb_integration(harness: E2ETestHarness, config: TestConfig) -> Result<()> {
    info!("=== Running Parquet/DuckDB Integration Test ===");
    
    let bucket = format!("parquet-test-{}", rand::random::<u32>());
    harness.create_bucket(&bucket).await?;
    
    // Upload multiple parquet files
    let num_files = 5;
    let records_per_file = 1000;
    
    for i in 0..num_files {
        let key = format!("data/partition={}/file_{}.parquet", i % 2, i);
        let data = generate_parquet_data(records_per_file)?;
        
        harness.put_object(&bucket, &key, &data).await?;
        info!("Uploaded parquet file: {}/{}", bucket, key);
    }
    
    // List all objects to verify
    let objects = harness.list_objects(&bucket).await?;
    assert_eq!(objects.len(), num_files);
    
    // Query using DuckDB with S3 API
    let conn = Connection::open_in_memory()?;
    
    // Install and load httpfs extension for S3 support
    conn.execute("INSTALL httpfs;", [])?;
    conn.execute("LOAD httpfs;", [])?;
    
    // Configure S3 settings for local endpoint
    conn.execute(&format!(
        "SET s3_endpoint='localhost:30082';
         SET s3_access_key_id='test';
         SET s3_secret_access_key='test';
         SET s3_use_ssl=false;
         SET s3_url_style='path';"
    ), [])?;
    
    // Query parquet files directly from S3
    let query = format!(
        "SELECT 
            partition,
            COUNT(*) as record_count,
            SUM(value) as total_value,
            AVG(value) as avg_value
         FROM read_parquet('s3://{}/data/partition=*/file_*.parquet', hive_partitioning=true)
         GROUP BY partition
         ORDER BY partition",
        bucket
    );
    
    let mut stmt = conn.prepare(&query)?;
    let results = stmt.query_map([], |row| {
        Ok((
            row.get::<_, i32>(0)?,     // partition
            row.get::<_, i32>(1)?,     // count
            row.get::<_, i64>(2)?,     // sum
            row.get::<_, f64>(3)?,     // avg
        ))
    })?;
    
    let mut partition_stats = Vec::new();
    for result in results {
        partition_stats.push(result?);
    }
    
    // Verify results
    assert_eq!(partition_stats.len(), 2); // We have 2 partitions (0 and 1)
    
    for (partition, count, sum, avg) in partition_stats {
        info!("Partition {}: {} records, sum={}, avg={:.2}", 
              partition, count, sum, avg);
        
        // Each partition should have either 2 or 3 files depending on distribution
        assert!(count >= records_per_file as i32 * 2);
        assert!(count <= records_per_file as i32 * 3);
    }
    
    // Test filtering with WHERE clause
    let filter_query = format!(
        "SELECT COUNT(*) as count
         FROM read_parquet('s3://{}/data/partition=*/file_*.parquet')
         WHERE value > 5000",
        bucket
    );
    
    let count: i32 = conn.query_row(&filter_query, [], |row| row.get(0))?;
    info!("Records with value > 5000: {}", count);
    assert!(count > 0);
    
    // Test aggregation across all files
    let total_query = format!(
        "SELECT 
            COUNT(*) as total_records,
            MIN(id) as min_id,
            MAX(id) as max_id
         FROM read_parquet('s3://{}/data/partition=*/file_*.parquet')",
        bucket
    );
    
    let (total_records, min_id, max_id): (i32, i32, i32) = 
        conn.query_row(&total_query, [], |row| {
            Ok((row.get(0)?, row.get(1)?, row.get(2)?))
        })?;
    
    info!("Total records: {}, ID range: {} to {}", total_records, min_id, max_id);
    assert_eq!(total_records, (num_files * records_per_file) as i32);
    assert_eq!(min_id, 0);
    assert_eq!(max_id, (records_per_file - 1) as i32);
    
    // Clean up
    for object in objects {
        harness.delete_object(&bucket, &object).await?;
    }
    harness.delete_bucket(&bucket).await?;
    
    info!("✅ Parquet/DuckDB integration test passed!");
    Ok(())
}

/// Test large parquet file handling
pub async fn test_large_parquet_files(harness: E2ETestHarness, config: TestConfig) -> Result<()> {
    info!("=== Running Large Parquet Files Test ===");
    
    let bucket = format!("large-parquet-{}", rand::random::<u32>());
    harness.create_bucket(&bucket).await?;
    
    // Create a large parquet file (10MB+)
    let large_records = 1_000_000;
    let key = "large_data.parquet";
    let data = generate_parquet_data(large_records)?;
    
    info!("Generated large parquet file: {} bytes", data.len());
    harness.put_object(&bucket, key, &data).await?;
    
    // Verify we can read it back
    let retrieved = harness.get_object(&bucket, key).await?;
    assert_eq!(data.len(), retrieved.len());
    
    // Query with DuckDB to ensure it works with large files
    let conn = Connection::open_in_memory()?;
    conn.execute("INSTALL httpfs; LOAD httpfs;", [])?;
    conn.execute(&format!(
        "SET s3_endpoint='localhost:30082';
         SET s3_access_key_id='test';
         SET s3_secret_access_key='test';
         SET s3_use_ssl=false;
         SET s3_url_style='path';"
    ), [])?;
    
    let count: i32 = conn.query_row(
        &format!("SELECT COUNT(*) FROM read_parquet('s3://{}/{}')", bucket, key),
        [],
        |row| row.get(0)
    )?;
    
    assert_eq!(count, large_records as i32);
    info!("Successfully queried large parquet file with {} records", count);
    
    // Clean up
    harness.delete_object(&bucket, key).await?;
    harness.delete_bucket(&bucket).await?;
    
    info!("✅ Large parquet files test passed!");
    Ok(())
}