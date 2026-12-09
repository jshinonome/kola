use std::io::Read;

use lz4_flex::frame::FrameDecoder;
use polars::frame::DataFrame;
use xxhash_rust::xxh32;

use crate::errors::KolaError;
use crate::serde6;
use crate::types::{MsgType, K};

const COMPRESSED_MAGIC: &[u8] = b"kxzipped";
const FOOTER_HEADER_BYTES: usize = 32;
const BLOCK_METADATA_BYTES: usize = 8;

fn invalid_table(message: impl ToString) -> KolaError {
    KolaError::DeserializationErr(message.to_string())
}

pub fn read_j6_binary_table(path: &str) -> Result<DataFrame, KolaError> {
    let mut buffer = std::fs::read(path)?;
    if buffer.starts_with(COMPRESSED_MAGIC) {
        buffer = unzip(&buffer)?;
    }
    let payload = buffer
        .get(2..)
        .ok_or_else(|| invalid_table("Incomplete q table header"))?;
    match deserialize_j6(payload)? {
        K::DataFrame(table) => Ok(table),
        _ => Err(invalid_table("Not a table")),
    }
}

fn footer_size(block_count: usize) -> Result<usize, KolaError> {
    block_count
        .checked_mul(BLOCK_METADATA_BYTES)
        .and_then(|size| size.checked_add(FOOTER_HEADER_BYTES + size_of::<u64>()))
        .ok_or_else(|| invalid_table("Invalid q compressed table block count"))
}

pub fn unzip(buf: &[u8]) -> Result<Vec<u8>, KolaError> {
    if !buf.starts_with(COMPRESSED_MAGIC) {
        return Err(invalid_table("Invalid q compressed table header"));
    }
    if buf.len() < COMPRESSED_MAGIC.len() + FOOTER_HEADER_BYTES + size_of::<u64>() {
        return Err(invalid_table("Incomplete q compressed table footer"));
    }
    let block_count = usize::try_from(u64::from_le_bytes(*buf.last_chunk::<8>().unwrap()))
        .map_err(invalid_table)?;
    let footer_index = buf
        .len()
        .checked_sub(footer_size(block_count)?)
        .filter(|index| *index >= COMPRESSED_MAGIC.len())
        .ok_or_else(|| invalid_table("Incomplete q compressed table footer"))?;
    unzip_lz4(buf, footer_index, block_count)
}

pub fn unzip_lz4(
    buf: &[u8],
    footer_index: usize,
    block_count: usize,
) -> Result<Vec<u8>, KolaError> {
    let (data, footer) = buf
        .split_at_checked(footer_index)
        .filter(|(data, _)| data.starts_with(COMPRESSED_MAGIC))
        .ok_or_else(|| invalid_table("Invalid q compressed table bounds"))?;
    if footer.len() != footer_size(block_count)? {
        return Err(invalid_table("Invalid q compressed table footer length"));
    }
    if footer[4] != 4 {
        return Err(invalid_table(format!(
            "Unsupported q compression algorithm {}",
            footer[4]
        )));
    }
    let uncompressed_len = u64::from_le_bytes(footer[8..16].try_into().unwrap());
    let block_size = u64::from_le_bytes(footer[24..32].try_into().unwrap());
    if !block_size.is_power_of_two() || !(4096..=4_194_304).contains(&block_size) {
        return Err(invalid_table("Invalid q compression block size"));
    }
    if uncompressed_len > (block_count as u64).saturating_mul(block_size)
        || usize::try_from(uncompressed_len).is_err()
    {
        return Err(invalid_table("Invalid q compressed table unpacked size"));
    }

    // Rebuild the LZ4 frame using the smallest supported block limit that fits.
    let block_descriptor = match block_size {
        0..=65_536 => 0x40,
        65_537..=262_144 => 0x50,
        262_145..=1_048_576 => 0x60,
        _ => 0x70,
    };
    let mut frame = Vec::new();
    let mut data = &data[COMPRESSED_MAGIC.len()..];
    let frame_capacity = data
        .len()
        .checked_add(block_count * 4 + 19)
        .ok_or_else(|| invalid_table("Invalid q compressed table frame size"))?;
    frame
        .try_reserve_exact(frame_capacity)
        .map_err(invalid_table)?;
    frame.extend_from_slice(&[4, 34, 77, 24, 0x68, block_descriptor]);
    frame.extend_from_slice(&uncompressed_len.to_le_bytes());
    frame.push((xxh32::xxh32(&frame[4..], 0) >> 8) as u8);
    for block in footer[FOOTER_HEADER_BYTES..footer.len() - size_of::<u64>()]
        .chunks_exact(BLOCK_METADATA_BYTES)
    {
        let length = u32::from_le_bytes(block[..4].try_into().unwrap());
        let stored_len = (length & 0x7fff_ffff) as usize;
        let (payload, rest) = data
            .split_at_checked(stored_len)
            .filter(|(payload, _)| !payload.is_empty())
            .ok_or_else(|| invalid_table("Incomplete q compressed table block"))?;
        frame.extend_from_slice(&block[..4]);
        frame.extend_from_slice(payload);
        data = rest;
    }
    frame.extend_from_slice(&[0; 4]);

    let mut unzipped = Vec::new();
    FrameDecoder::new(frame.as_slice())
        .take(uncompressed_len.saturating_add(1))
        .read_to_end(&mut unzipped)
        .map_err(invalid_table)?;
    if unzipped.len() as u64 != uncompressed_len {
        return Err(invalid_table(
            "Unpacked q table size differs from its footer",
        ));
    }
    Ok(unzipped)
}

pub fn generate_j6_ipc_msg(
    msg_type: MsgType,
    enable_compression: bool,
    k: K,
) -> Result<Vec<u8>, KolaError> {
    let mut vec = serde6::serialize_with_prefix(&k, &[1, msg_type as u8, 0, 0, 0, 0, 0, 0])?;
    let length = vec.len();
    vec[3] = (length >> 32) as u8;
    vec[4..8].copy_from_slice(&(length as u32).to_le_bytes());
    if enable_compression {
        Ok(serde6::compress(vec))
    } else {
        Ok(vec)
    }
}

pub fn deserialize_j6(buf: &[u8]) -> Result<K, KolaError> {
    serde6::deserialize(buf, &mut 0, false)
}

#[cfg(test)]
mod tests {
    use polars::{
        datatypes::DataType,
        frame::DataFrame,
        prelude::{Categories, NamedFrom},
        series::Series,
    };
    use polars_arrow::array::Utf8Array;

    use crate::{io, serde6::deserialize};

    #[test]
    fn unzip_lz4() {
        let zipped: Vec<u8> = [
            107, 120, 122, 105, 112, 112, 101, 100, 241, 11, 255, 1, 98, 0, 99, 11, 0, 3, 0, 0, 0,
            115, 121, 109, 0, 113, 116, 121, 0, 112, 114, 105, 99, 101, 0, 0, 20, 0, 177, 11, 0, 2,
            0, 0, 0, 97, 0, 98, 0, 7, 10, 0, 34, 1, 0, 1, 0, 4, 8, 0, 17, 9, 22, 0, 2, 1, 0, 160,
            240, 63, 0, 0, 0, 0, 0, 0, 240, 63, 3, 0, 0, 0, 4, 6, 0, 0, 85, 0, 0, 0, 0, 0, 0, 0,
            78, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0, 0, 0, 70, 0, 0, 0, 4, 0, 0, 0, 1, 0, 0, 0,
            0, 0, 0, 0,
        ]
        .to_vec();
        let unzipped: Vec<u8> = [
            255, 1, 98, 0, 99, 11, 0, 3, 0, 0, 0, 115, 121, 109, 0, 113, 116, 121, 0, 112, 114,
            105, 99, 101, 0, 0, 0, 3, 0, 0, 0, 11, 0, 2, 0, 0, 0, 97, 0, 98, 0, 7, 0, 2, 0, 0, 0,
            1, 0, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 9, 0, 2, 0, 0, 0, 0, 0, 0, 0, 0, 0,
            240, 63, 0, 0, 0, 0, 0, 0, 240, 63,
        ]
        .to_vec();
        assert_eq!(io::unzip(&zipped).unwrap(), unzipped);
        let k = deserialize(&unzipped, &mut 2, false).unwrap();
        let df: DataFrame = k.try_into().unwrap();
        let sym = Series::from_arrow(
            "sym".into(),
            Utf8Array::<i64>::from([Some("a"), Some("b")]).boxed(),
        )
        .unwrap()
        .cast(&DataType::Categorical(
            Categories::global(),
            Categories::global().mapping(),
        ))
        .unwrap();
        let qty = Series::new("qty".into(), [1i64, 1].as_ref());
        let price = Series::new("price".into(), [1.0f64, 1.0].as_ref());
        let expect =
            DataFrame::new_infer_height(vec![sym.into(), qty.into(), price.into()]).unwrap();
        assert_eq!(df, expect);
    }
}
