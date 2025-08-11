use std::sync::Arc;
use tokio::sync::RwLock;
use lru::LruCache;
use std::num::NonZeroUsize;
use tracing::{info, debug};

/// Parquet file metadata that we cache
#[derive(Clone, Debug)]
pub struct ParquetMetadata {
    /// The raw footer bytes
    pub footer_bytes: Vec<u8>,
    /// File size to validate consistency
    pub file_size: u64,
    /// Object version/etag for cache invalidation
    pub etag: String,
}

/// LRU cache for parquet metadata
pub struct ParquetMetadataCache {
    /// The actual LRU cache
    cache: Arc<RwLock<LruCache<String, ParquetMetadata>>>,
    /// Maximum cache size in bytes
    max_bytes: usize,
    /// Current cache size in bytes
    current_bytes: Arc<RwLock<usize>>,
}

impl ParquetMetadataCache {
    /// Create a new cache with specified capacity
    pub fn new(max_entries: usize, max_bytes: usize) -> Self {
        let cache = LruCache::new(
            NonZeroUsize::new(max_entries).expect("max_entries must be > 0")
        );
        
        Self {
            cache: Arc::new(RwLock::new(cache)),
            max_bytes,
            current_bytes: Arc::new(RwLock::new(0)),
        }
    }
    
    /// Generate cache key from bucket and object key
    fn cache_key(bucket: &str, key: &str) -> String {
        format!("{}/{}", bucket, key)
    }
    
    /// Get metadata from cache if present and valid
    pub async fn get(&self, bucket: &str, key: &str, etag: &str) -> Option<ParquetMetadata> {
        let cache_key = Self::cache_key(bucket, key);
        let mut cache = self.cache.write().await;
        
        if let Some(metadata) = cache.get(&cache_key) {
            // Check if etag matches (object hasn't changed)
            if metadata.etag == etag {
                debug!(
                    bucket = %bucket,
                    key = %key,
                    footer_size = metadata.footer_bytes.len(),
                    "Parquet metadata cache hit"
                );
                return Some(metadata.clone());
            } else {
                // Object has changed, remove stale entry
                debug!(
                    bucket = %bucket,
                    key = %key,
                    cached_etag = %metadata.etag,
                    current_etag = %etag,
                    "Parquet metadata cache stale, evicting"
                );
                let size = metadata.footer_bytes.len();
                cache.pop(&cache_key);
                let mut current = self.current_bytes.write().await;
                *current = current.saturating_sub(size);
            }
        }
        
        debug!(
            bucket = %bucket,
            key = %key,
            "Parquet metadata cache miss"
        );
        None
    }
    
    /// Put metadata into cache
    pub async fn put(&self, bucket: &str, key: &str, metadata: ParquetMetadata) {
        let cache_key = Self::cache_key(bucket, key);
        let entry_size = metadata.footer_bytes.len();
        
        // Check if we have space
        let mut current_size = self.current_bytes.write().await;
        if *current_size + entry_size > self.max_bytes {
            // Need to evict entries to make space
            let mut cache = self.cache.write().await;
            
            while *current_size + entry_size > self.max_bytes && !cache.is_empty() {
                // Pop least recently used
                if let Some((_, evicted)) = cache.pop_lru() {
                    *current_size = current_size.saturating_sub(evicted.footer_bytes.len());
                }
            }
            
            // If still not enough space, don't cache
            if *current_size + entry_size > self.max_bytes {
                info!(
                    bucket = %bucket,
                    key = %key,
                    entry_size = entry_size,
                    max_bytes = self.max_bytes,
                    "Parquet metadata too large to cache"
                );
                return;
            }
            
            // Insert the new entry
            if let Some(old) = cache.put(cache_key.clone(), metadata.clone()) {
                *current_size = current_size.saturating_sub(old.footer_bytes.len());
            }
            *current_size += entry_size;
        } else {
            // Have space, just insert
            let mut cache = self.cache.write().await;
            if let Some(old) = cache.put(cache_key.clone(), metadata.clone()) {
                *current_size = current_size.saturating_sub(old.footer_bytes.len());
            }
            *current_size += entry_size;
        }
        
        info!(
            bucket = %bucket,
            key = %key,
            footer_size = entry_size,
            cache_size = *current_size,
            "Cached parquet metadata"
        );
    }
    
    /// Clear all entries from cache
    pub async fn clear(&self) {
        let mut cache = self.cache.write().await;
        cache.clear();
        let mut current = self.current_bytes.write().await;
        *current = 0;
        info!("Cleared parquet metadata cache");
    }
    
    /// Get cache statistics
    pub async fn stats(&self) -> (usize, usize, usize) {
        let cache = self.cache.read().await;
        let current_bytes = *self.current_bytes.read().await;
        (cache.len(), current_bytes, self.max_bytes)
    }
}

/// Extract parquet footer from object data
/// Parquet files have their metadata in a footer at the end of the file
pub fn extract_parquet_footer(data: &[u8]) -> Option<Vec<u8>> {
    // Parquet magic bytes "PAR1" at start and end
    const MAGIC: &[u8] = b"PAR1";
    const FOOTER_SIZE_OFFSET: usize = 8; // 4 bytes magic + 4 bytes footer length
    
    if data.len() < FOOTER_SIZE_OFFSET + MAGIC.len() {
        return None;
    }
    
    // Check magic bytes at end
    let end_magic = &data[data.len() - MAGIC.len()..];
    if end_magic != MAGIC {
        return None;
    }
    
    // Read footer length (4 bytes before magic)
    let footer_len_bytes = &data[data.len() - FOOTER_SIZE_OFFSET..data.len() - MAGIC.len()];
    let footer_len = u32::from_le_bytes([
        footer_len_bytes[0],
        footer_len_bytes[1],
        footer_len_bytes[2],
        footer_len_bytes[3],
    ]) as usize;
    
    // Validate footer length
    if footer_len > data.len() - FOOTER_SIZE_OFFSET {
        return None;
    }
    
    // Extract footer bytes (includes metadata + footer length + magic)
    let footer_start = data.len() - FOOTER_SIZE_OFFSET - footer_len;
    Some(data[footer_start..].to_vec())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_cache_basic_operations() {
        let cache = ParquetMetadataCache::new(10, 1024 * 1024); // 1MB cache
        
        let metadata = ParquetMetadata {
            footer_bytes: vec![1, 2, 3, 4, 5],
            file_size: 1000,
            etag: "test-etag".to_string(),
        };
        
        // Test put and get
        cache.put("bucket1", "key1", metadata.clone()).await;
        let retrieved = cache.get("bucket1", "key1", "test-etag").await;
        assert!(retrieved.is_some());
        assert_eq!(retrieved.unwrap().footer_bytes, vec![1, 2, 3, 4, 5]);
        
        // Test cache miss
        let miss = cache.get("bucket1", "key2", "test-etag").await;
        assert!(miss.is_none());
        
        // Test stale etag
        let stale = cache.get("bucket1", "key1", "different-etag").await;
        assert!(stale.is_none());
    }
    
    #[tokio::test]
    async fn test_cache_eviction() {
        let cache = ParquetMetadataCache::new(2, 100); // Small cache
        
        let metadata1 = ParquetMetadata {
            footer_bytes: vec![0; 40],
            file_size: 1000,
            etag: "etag1".to_string(),
        };
        
        let metadata2 = ParquetMetadata {
            footer_bytes: vec![0; 40],
            file_size: 2000,
            etag: "etag2".to_string(),
        };
        
        let metadata3 = ParquetMetadata {
            footer_bytes: vec![0; 40],
            file_size: 3000,
            etag: "etag3".to_string(),
        };
        
        // Add entries
        cache.put("bucket", "key1", metadata1).await;
        cache.put("bucket", "key2", metadata2).await;
        
        // This should evict key1 (LRU)
        cache.put("bucket", "key3", metadata3).await;
        
        // key1 should be evicted
        assert!(cache.get("bucket", "key1", "etag1").await.is_none());
        assert!(cache.get("bucket", "key2", "etag2").await.is_some());
        assert!(cache.get("bucket", "key3", "etag3").await.is_some());
    }
    
    #[test]
    fn test_extract_parquet_footer() {
        // Create a mock parquet file
        let mut data = vec![0u8; 1000];
        let footer_content = b"metadata_here";
        let footer_len = footer_content.len() as u32;
        
        // Write footer
        let footer_start = data.len() - 8 - footer_content.len();
        data[footer_start..footer_start + footer_content.len()].copy_from_slice(footer_content);
        
        // Write footer length (little endian)
        let footer_len_start = data.len() - 8;
        data[footer_len_start..footer_len_start + 4].copy_from_slice(&footer_len.to_le_bytes());
        
        // Write magic bytes
        data[data.len() - 4..].copy_from_slice(b"PAR1");
        
        // Test extraction
        let footer = extract_parquet_footer(&data);
        assert!(footer.is_some());
        
        let footer = footer.unwrap();
        assert_eq!(footer.len(), footer_content.len() + 8);
        
        // Test non-parquet file
        let non_parquet = vec![0u8; 100];
        assert!(extract_parquet_footer(&non_parquet).is_none());
    }
}