use reed_solomon_erasure::galois_8::ReedSolomon;
use reed_solomon_erasure::{Error as RSError};
use crate::EdgeObjectError;
use std::io::Read;

pub struct ErasureCoder {
    rs: ReedSolomon,
    k: u16, // data shards
    m: u16, // parity shards
}

impl ErasureCoder {
    pub fn new(k: u16, m: u16) -> Result<Self, EdgeObjectError> {
        let rs = ReedSolomon::new(k as usize, m as usize)
            .map_err(|e| EdgeObjectError::ErasureCoding(e.to_string()))?;
        
        Ok(Self { rs, k, m })
    }
    
    pub fn k(&self) -> u16 { self.k }
    pub fn m(&self) -> u16 { self.m }
    pub fn total_shards(&self) -> u16 { self.k + self.m }
    
    pub fn encode(&self, data: &[u8]) -> Result<Vec<Vec<u8>>, EdgeObjectError> {
        let shard_len = (data.len() + self.k as usize - 1) / self.k as usize; // ceiling division
        
        let mut shards: Vec<Vec<u8>> = Vec::with_capacity(self.total_shards() as usize);
        
        // Data shards - split input across k shards, padding last shard if needed
        for i in 0..self.k as usize {
            let start = i * shard_len;
            let end = std::cmp::min(start + shard_len, data.len());
            
            if start < data.len() {
                let mut shard = data[start..end].to_vec();
                // Pad to shard_len with zeros
                shard.resize(shard_len, 0);
                shards.push(shard);
            } else {
                // Empty shard, filled with zeros
                shards.push(vec![0; shard_len]);
            }
        }
        
        // Parity shards - initialized to correct size
        for _ in 0..self.m as usize {
            shards.push(vec![0; shard_len]);
        }
        
        self.rs.encode(&mut shards)
            .map_err(|e| EdgeObjectError::ErasureCoding(e.to_string()))?;
        
        Ok(shards)
    }
    
    pub fn decode(&self, mut shards: Vec<Option<Vec<u8>>>, data_len: u64) -> Result<Vec<u8>, EdgeObjectError> {
        // Convert shards to mutable slices for reconstruction
        let mut shard_slices: Vec<Option<Vec<u8>>> = shards;
        
        self.rs.reconstruct(&mut shard_slices)
            .map_err(|e| EdgeObjectError::ErasureCoding(e.to_string()))?;
        
        // Reconstruct original data from the first k shards
        let mut result = Vec::new();
        let shard_len = if !shard_slices.is_empty() && shard_slices[0].is_some() {
            shard_slices[0].as_ref().unwrap().len()
        } else {
            return Err(EdgeObjectError::ErasureCoding("No shards available".to_string()));
        };
        
        for i in 0..self.k as usize {
            if let Some(ref shard) = shard_slices[i] {
                result.extend_from_slice(shard);
            } else {
                return Err(EdgeObjectError::ErasureCoding(format!("Missing data shard {}", i)));
            }
        }
        
        // Trim to actual data length
        result.truncate(data_len as usize);
        Ok(result)
    }
    
    pub fn verify_integrity(&self, shards: &[Option<Vec<u8>>]) -> Result<bool, EdgeObjectError> {
        // Check if we can reconstruct with available shards
        let available = shards.iter().filter(|s| s.is_some()).count();
        Ok(available >= self.k as usize)
    }
    
    pub fn missing_shard_indices(&self, shard_availability: &[bool]) -> Vec<u16> {
        shard_availability.iter()
            .enumerate()
            .filter_map(|(i, &available)| if !available { Some(i as u16) } else { None })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rand::Rng;
    
    #[test]
    fn test_encode_decode_simple() {
        let coder = ErasureCoder::new(2, 1).unwrap();
        let data = b"Hello, World!";
        
        let shards = coder.encode(data).unwrap();
        assert_eq!(shards.len(), 3);
        
        // Test full reconstruction
        let shard_options: Vec<Option<Vec<u8>>> = shards.into_iter().map(Some).collect();
        let decoded = coder.decode(shard_options, data.len() as u64).unwrap();
        assert_eq!(&decoded, data);
    }
    
    #[test]
    fn test_decode_with_missing_shard() {
        let coder = ErasureCoder::new(2, 1).unwrap();
        let data = b"Hello, World! This is a longer message for testing.";
        
        let shards = coder.encode(data).unwrap();
        
        // Remove one shard (simulate loss)
        let mut shard_options: Vec<Option<Vec<u8>>> = shards.into_iter().map(Some).collect();
        shard_options[1] = None; // Remove second shard
        
        let decoded = coder.decode(shard_options, data.len() as u64).unwrap();
        assert_eq!(&decoded, data);
    }
    
    #[test]
    fn test_decode_with_too_many_missing() {
        let coder = ErasureCoder::new(2, 1).unwrap();
        let data = b"Hello, World!";
        
        let shards = coder.encode(data).unwrap();
        
        // Remove too many shards
        let mut shard_options: Vec<Option<Vec<u8>>> = shards.into_iter().map(Some).collect();
        shard_options[0] = None;
        shard_options[1] = None; // Remove both data shards
        
        assert!(coder.decode(shard_options, data.len() as u64).is_err());
    }
    
    #[test]
    fn test_large_data() {
        let coder = ErasureCoder::new(3, 2).unwrap();
        let mut rng = rand::thread_rng();
        let data: Vec<u8> = (0..10000).map(|_| rng.gen()).collect();
        
        let shards = coder.encode(&data).unwrap();
        assert_eq!(shards.len(), 5);
        
        // Test with one missing shard
        let mut shard_options: Vec<Option<Vec<u8>>> = shards.into_iter().map(Some).collect();
        shard_options[2] = None;
        
        let decoded = coder.decode(shard_options, data.len() as u64).unwrap();
        assert_eq!(decoded, data);
    }
    
    #[test]
    fn test_verify_integrity() {
        let coder = ErasureCoder::new(2, 1).unwrap();
        let data = b"test";
        let shards = coder.encode(data).unwrap();
        let shard_options: Vec<Option<Vec<u8>>> = shards.into_iter().map(Some).collect();
        
        assert!(coder.verify_integrity(&shard_options).unwrap());
        
        // Test with insufficient shards
        let mut insufficient = shard_options;
        insufficient[0] = None;
        insufficient[1] = None;
        assert!(!coder.verify_integrity(&insufficient).unwrap());
    }
}