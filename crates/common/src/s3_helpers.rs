use s3s::{S3Error, S3ErrorCode, S3Result};
use std::fmt;
use thiserror::Error;

#[derive(Error, Debug)]
pub enum EdgeObjectError {
    #[error("IO error: {0}")]
    Io(#[from] std::io::Error),
    
    #[error("Serde error: {0}")]
    Serde(#[from] serde_json::Error),
    
    #[error("HTTP error: {0}")]
    Http(#[from] reqwest::Error),
    
    #[error("Database transaction error: {0}")]
    DatabaseTransaction(#[from] redb::TransactionError),
    
    #[error("Database table error: {0}")]
    DatabaseTable(#[from] redb::TableError),
    
    #[error("Database storage error: {0}")]
    DatabaseStorage(#[from] redb::StorageError),
    
    #[error("Database commit error: {0}")]
    DatabaseCommit(#[from] redb::CommitError),
    
    #[error("Database compaction error: {0}")]
    DatabaseCompaction(#[from] redb::CompactionError),
    
    
    #[error("Database error: {0}")]
    Database(String),
    
    #[error("Bucket not found: {bucket}")]
    BucketNotFound { bucket: String },
    
    #[error("Object not found: {bucket}/{key}")]
    ObjectNotFound { bucket: String, key: String },
    
    #[error("Bucket already exists: {bucket}")]
    BucketAlreadyExists { bucket: String },
    
    #[error("Invalid range: {range}")]
    InvalidRange { range: String },
    
    #[error("Insufficient storage nodes for k={k}, m={m}, available={available}")]
    InsufficientNodes { k: u16, m: u16, available: usize },
    
    #[error("Erasure coding error: {0}")]
    ErasureCoding(String),
    
    #[error("Node unavailable: {node_id}")]
    NodeUnavailable { node_id: String },
    
    #[error("Metadata corruption: {message}")]
    MetadataCorruption { message: String },
    
    #[error("Precondition failed: {message}")]
    PreconditionFailed { message: String },
}

impl From<EdgeObjectError> for S3Error {
    fn from(err: EdgeObjectError) -> Self {
        match err {
            EdgeObjectError::BucketNotFound { .. } => S3Error::new(
                S3ErrorCode::NoSuchBucket,
            ),
            EdgeObjectError::ObjectNotFound { .. } => S3Error::new(
                S3ErrorCode::NoSuchKey,
            ),
            EdgeObjectError::BucketAlreadyExists { .. } => S3Error::new(
                S3ErrorCode::BucketAlreadyExists,
            ),
            EdgeObjectError::InvalidRange { .. } => S3Error::new(
                S3ErrorCode::InvalidRange,
            ),
            EdgeObjectError::PreconditionFailed { .. } => S3Error::new(
                S3ErrorCode::PreconditionFailed,
            ),
            _ => S3Error::new(
                S3ErrorCode::InternalError,
            ),
        }
    }
}

pub fn format_iso8601(timestamp: std::time::SystemTime) -> String {
    use std::time::UNIX_EPOCH;
    let duration = timestamp.duration_since(UNIX_EPOCH).unwrap_or_default();
    let secs = duration.as_secs();
    let subsec_millis = duration.subsec_millis();
    
    let datetime = time::OffsetDateTime::from_unix_timestamp(secs as i64)
        .unwrap_or_else(|_| time::OffsetDateTime::UNIX_EPOCH);
    
    format!("{}.{:03}Z", 
        datetime.format(&time::format_description::well_known::Rfc3339).unwrap(),
        subsec_millis
    )
}

pub fn parse_iso8601(s: &str) -> Result<std::time::SystemTime, EdgeObjectError> {
    use std::time::{Duration, UNIX_EPOCH};
    
    // Simple RFC3339 parsing - in production you'd use chrono or time crate
    // This is a minimal implementation for the requirements
    let datetime = time::OffsetDateTime::parse(s, &time::format_description::well_known::Rfc3339)
        .map_err(|e| EdgeObjectError::MetadataCorruption { message: format!("Invalid timestamp: {}", e) })?;
    
    let timestamp = datetime.unix_timestamp() as u64;
    Ok(UNIX_EPOCH + Duration::from_secs(timestamp))
}

pub fn parse_range_header(range: &str, content_length: u64) -> Result<Option<(u64, u64)>, EdgeObjectError> {
    if !range.starts_with("bytes=") {
        return Err(EdgeObjectError::InvalidRange { range: range.to_string() });
    }
    
    let range = &range[6..]; // Remove "bytes="
    
    if let Some((start_str, end_str)) = range.split_once('-') {
        let start = if start_str.is_empty() {
            // Suffix range: -500
            let suffix_len: u64 = end_str.parse()
                .map_err(|_| EdgeObjectError::InvalidRange { range: range.to_string() })?;
            content_length.saturating_sub(suffix_len)
        } else {
            start_str.parse()
                .map_err(|_| EdgeObjectError::InvalidRange { range: range.to_string() })?
        };
        
        let end = if end_str.is_empty() {
            // Prefix range: 500-
            content_length - 1
        } else if start_str.is_empty() {
            // Suffix range: -500, end is content_length - 1
            content_length - 1
        } else {
            // Normal range: 100-200
            end_str.parse()
                .map_err(|_| EdgeObjectError::InvalidRange { range: range.to_string() })?
        };
        
        if start <= end && start < content_length {
            Ok(Some((start, end.min(content_length - 1))))
        } else {
            Err(EdgeObjectError::InvalidRange { range: range.to_string() })
        }
    } else {
        Err(EdgeObjectError::InvalidRange { range: range.to_string() })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    
    #[test]
    fn test_parse_range_header() {
        // Normal range
        assert_eq!(
            parse_range_header("bytes=0-499", 1000).unwrap(),
            Some((0, 499))
        );
        
        // Prefix range
        assert_eq!(
            parse_range_header("bytes=500-", 1000).unwrap(),
            Some((500, 999))
        );
        
        // Suffix range
        assert_eq!(
            parse_range_header("bytes=-500", 1000).unwrap(),
            Some((500, 999))
        );
        
        // Invalid range
        assert!(parse_range_header("bytes=500-400", 1000).is_err());
        assert!(parse_range_header("bytes=1000-1100", 1000).is_err());
    }
    
    #[test]
    fn test_error_conversion() {
        let err = EdgeObjectError::BucketNotFound { bucket: "test".to_string() };
        let s3_err: S3Error = err.into();
        assert_eq!(s3_err.code(), &S3ErrorCode::NoSuchBucket);
    }
}