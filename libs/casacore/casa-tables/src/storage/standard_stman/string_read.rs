// SPDX-License-Identifier: LGPL-3.0-or-later
//! Decode SSM strings with one reusable payload bucket per column read.

use std::collections::HashSet;

use super::bucket_reader::LastBucket;
use super::{
    DataRead, SSM_HEADER_SIZE, SsmHeader, StorageError, Value, read_i32_be, string_arrays,
};

const STRING_BUCKET_HEADER: usize = 16;

pub(super) fn read_ssm_string(
    file: &mut impl DataRead,
    header: &SsmHeader,
    buckets: &mut LastBucket,
    bucket_nr: i32,
    offset: i32,
    length: i32,
) -> Result<String, StorageError> {
    let bytes = read_ssm_string_bytes(file, header, buckets, bucket_nr, offset, length)?;
    String::from_utf8(bytes)
        .map_err(|e| StorageError::FormatMismatch(format!("SSM string is not valid UTF-8: {e}")))
}

pub(super) fn read_fixed_ssm_string(bytes: &[u8]) -> Result<String, StorageError> {
    let len = bytes
        .iter()
        .position(|&byte| byte == 0)
        .unwrap_or(bytes.len());
    std::str::from_utf8(&bytes[..len])
        .map(str::to_owned)
        .map_err(|e| {
            StorageError::FormatMismatch(format!("SSM fixed string is not valid UTF-8: {e}"))
        })
}

/// Read `length` bytes from the SSM string bucket chain starting at
/// `offset` in the data area of bucket `bucket_nr`: a string, or a string
/// array's elements. Data longer than a bucket's rest continues at the
/// start of the next bucket its header links (casacore's
/// `SSMStringHandler::getData`).
pub(super) fn read_ssm_string_bytes(
    file: &mut impl DataRead,
    header: &SsmHeader,
    buckets: &mut LastBucket,
    bucket_nr: i32,
    offset: i32,
    length: i32,
) -> Result<Vec<u8>, StorageError> {
    if length == 0 {
        return Ok(Vec::new());
    }
    if bucket_nr < 0 || offset < 0 || length < 0 {
        return Err(StorageError::FormatMismatch(format!(
            "invalid SSM string locator bucket={} offset={} length={}",
            bucket_nr, offset, length
        )));
    }
    let bucket_size = u64::from(header.bucket_size);
    let Some(payload_capacity) = bucket_size
        .checked_sub(STRING_BUCKET_HEADER as u64)
        .filter(|&cap| cap > 0)
    else {
        return Err(StorageError::FormatMismatch(format!(
            "SSM string bucket size {bucket_size} must exceed {STRING_BUCKET_HEADER}"
        )));
    };
    let max_file_buckets = file.data_len()?.saturating_sub(SSM_HEADER_SIZE) / bucket_size;
    let max_string_bytes = max_file_buckets.saturating_mul(payload_capacity);
    if (length as u64) > max_string_bytes {
        return Err(StorageError::FormatMismatch(format!(
            "SSM string length {length} exceeds file string capacity ({max_string_bytes} bytes)"
        )));
    }

    let mut result = Vec::new();
    result.try_reserve_exact(length as usize).map_err(|error| {
        StorageError::FormatMismatch(format!("cannot allocate SSM string buffer: {error}"))
    })?;
    let mut remaining = length as usize;
    let mut cur_bucket = bucket_nr;
    let mut cur_offset = offset as usize;
    let mut visited: Option<HashSet<i32>> = None;

    while remaining > 0 {
        if let Some(seen) = visited.as_mut()
            && !seen.insert(cur_bucket)
        {
            return Err(StorageError::FormatMismatch(format!(
                "SSM string bucket chain cycles at bucket {cur_bucket}"
            )));
        }
        let bucket = buckets.read(file, header, cur_bucket as u32)?;
        let Some(data_start) = STRING_BUCKET_HEADER.checked_add(cur_offset) else {
            return Err(StorageError::FormatMismatch(format!(
                "SSM string offset {cur_offset} overflows bucket {cur_bucket}"
            )));
        };
        let Some(available) = bucket
            .len()
            .checked_sub(data_start)
            .filter(|&avail| avail > 0)
        else {
            return Err(StorageError::FormatMismatch(format!(
                "SSM string offset {cur_offset} is beyond bucket {cur_bucket}"
            )));
        };
        let chunk = remaining.min(available);
        result.extend_from_slice(&bucket[data_start..data_start + chunk]);
        remaining -= chunk;

        if remaining > 0 {
            if visited.is_none() {
                let mut seen = HashSet::new();
                seen.insert(cur_bucket);
                visited = Some(seen);
            }
            // String bucket metadata (nextBucket) is always canonical (BE)
            // per C++ CanonicalConversion in SSMStringHandler.
            let next_bucket = read_i32_be(&bucket[12..16]);
            if next_bucket < 0 {
                return Err(StorageError::FormatMismatch(
                    "SSM string chain ended prematurely".to_string(),
                ));
            }
            cur_bucket = next_bucket;
            cur_offset = 0;
        }
    }

    Ok(result)
}

pub(super) fn read_ssm_string_array_value(
    file: &mut impl DataRead,
    header: &SsmHeader,
    buckets: &mut LastBucket,
    bucket_nr: i32,
    offset: i32,
    length: i32,
    fixed_shape: Option<&[i32]>,
) -> Result<Option<Value>, StorageError> {
    if length == 0 {
        return match fixed_shape {
            Some(shape) => string_arrays::decode_empty_fixed(shape).map(Some),
            None => Ok(None),
        };
    }
    let block = read_ssm_string_bytes(file, header, buckets, bucket_nr, offset, length)?;
    string_arrays::decode(&block, fixed_shape).map(Some)
}
