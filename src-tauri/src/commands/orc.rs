// ORC 文件处理命令
// 支持通过 StorageClient 流式按需读取 ORC 元数据与分页数据，
// 以及从内存字节（如压缩包内预览）直接解析 ORC 文件

use crate::storage::{get_storage_manager, traits::StorageClient};
use crate::utils::protocol_handler::ProtocolHandler;
use arrow::array::{
    Array, BinaryArray, BinaryViewArray, BooleanArray, FixedSizeBinaryArray, FixedSizeListArray,
    Float32Array, Float64Array, Int16Array, Int32Array, Int64Array, Int8Array, LargeBinaryArray,
    LargeListArray, LargeStringArray, ListArray, MapArray, RecordBatch, StringArray,
    StringViewArray, StructArray, UInt16Array, UInt32Array, UInt64Array, UInt8Array, UnionArray,
};
use arrow::datatypes::DataType as ArrowDataType;
use arrow::util::display::array_value_to_string;
use base64::Engine;
use bytes::{Buf, Bytes};
use chrono_tz::{Tz, TZ_VARIANTS};
use futures_util::future::BoxFuture;
use futures_util::StreamExt;
use orc_rust::compression::{Compression, Decompressor};
use orc_rust::proto::{CompressionKind, PostScript, StripeFooter};
use orc_rust::reader::metadata::FileMetadata;
use orc_rust::reader::{AsyncChunkReader, ChunkReader};
use orc_rust::schema::{DataType as OrcDataType, TimestampPrecision};
use orc_rust::stripe::StripeMetadata;
use orc_rust::ArrowReaderBuilder;
use prost::Message;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Number, Value};
use std::any::Any;
use std::collections::HashSet;
use std::io::{Error as IoError, ErrorKind, Read};
use std::ops::Range;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};

/// JavaScript Number.MAX_SAFE_INTEGER (2^53 - 1)
const MAX_SAFE_JS_INT: i64 = 9_007_199_254_740_991;

/// ORC 文件元数据结构
#[derive(Debug, Clone, Serialize, Deserialize, specta::Type)]
pub struct OrcMetadata {
    pub num_rows: String,
    pub num_columns: u32,
    pub columns: Vec<OrcColumn>,
    pub file_size: String,
    pub compression: Option<String>,
    pub stripe_count: u32,
}

/// ORC 列信息
#[derive(Debug, Clone, Serialize, Deserialize, specta::Type)]
pub struct OrcColumn {
    pub name: String,
    pub type_name: String,
    pub logical_type: Option<String>,
}

/// ORC 分页数据响应（使用 JSON 字符串保留原始类型与 NULL，同时兼容 specta-typescript 0.0.9）
#[derive(Debug, Clone, Serialize, Deserialize, specta::Type)]
pub struct OrcDataPage {
    pub rows_json: String,
    pub row_count: u32,
}

/// 单块未压缩 ORC 封装的最大字节数（用于将修正后的 StripeFooter 写回压缩文件）
const MAX_UNCOMPRESSED_ORC_BLOCK: usize = 65_536;

fn parse_iana_tz_insensitive(name: &str) -> Option<Tz> {
    if let Ok(tz) = name.parse::<Tz>() {
        return Some(tz);
    }
    TZ_VARIANTS
        .iter()
        .copied()
        .find(|tz| tz.name().eq_ignore_ascii_case(name))
}

fn parse_fixed_offset_to_etc_gmt(s: &str) -> Option<String> {
    // 跳过已有的 IANA Etc/GMT 前缀（其正负号语义与常规 GMT+N 相反）
    if s.get(..7)
        .is_some_and(|p| p.eq_ignore_ascii_case("Etc/GMT"))
    {
        return None;
    }

    let rest = match s.get(..3) {
        Some(prefix)
            if prefix.eq_ignore_ascii_case("GMT") || prefix.eq_ignore_ascii_case("UTC") =>
        {
            &s[3..]
        }
        _ => s,
    };

    let (is_positive, digits) = if let Some(d) = rest.strip_prefix('+') {
        (true, d)
    } else if let Some(d) = rest.strip_prefix('-') {
        (false, d)
    } else {
        return None;
    };

    let (hour_str, min_str) = if let Some((h, m)) = digits.split_once(':') {
        if !(1..=2).contains(&h.len())
            || m.len() != 2
            || !h.bytes().all(|b| b.is_ascii_digit())
            || !m.bytes().all(|b| b.is_ascii_digit())
        {
            return None;
        }
        (h, m)
    } else if digits.bytes().all(|b| b.is_ascii_digit()) {
        if (1..=2).contains(&digits.len()) {
            (digits, "00")
        } else if digits.len() == 4 {
            (&digits[..2], &digits[2..])
        } else {
            return None;
        }
    } else {
        return None;
    };

    let hour: u32 = hour_str.parse().ok()?;
    let min: u32 = min_str.parse().ok()?;
    if min != 0 {
        return None;
    }
    if hour == 0 {
        return Some("UTC".to_string());
    }
    // POSIX/IANA Etc/GMT 符号与 ISO 偏移相反：GMT+8 -> Etc/GMT-8，GMT-5 -> Etc/GMT+5
    if is_positive && hour <= 14 {
        Some(format!("Etc/GMT-{}", hour))
    } else if !is_positive && hour <= 12 {
        Some(format!("Etc/GMT+{}", hour))
    } else {
        None
    }
}

/// 将 ORC stripe footer 中非标准 writer_timezone 规范化为 chrono-tz 可识别的 IANA 名称；
/// 无法映射则返回 None（由 orc-rust 回退为 UTC），避免 orc-rust 0.8.0 在 stripe.rs:234 unwrap panic。
fn normalize_writer_timezone(raw: &str) -> Option<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return None;
    }
    if trimmed.parse::<Tz>().is_ok() {
        return Some(trimmed.to_string());
    }
    if let Some(tz) = parse_iana_tz_insensitive(trimmed) {
        return Some(tz.name().to_string());
    }
    if trimmed.eq_ignore_ascii_case("Z") {
        return Some("UTC".to_string());
    }
    if let Some(etc) = parse_fixed_offset_to_etc_gmt(trimmed) {
        if etc.parse::<Tz>().is_ok() {
            return Some(etc);
        }
    }

    let alias = match trimmed.to_ascii_lowercase().as_str() {
        "asia/beijing" | "beijing" | "asia/peking" | "ctt" | "china standard time" => {
            Some("Asia/Shanghai")
        }
        "jst" | "tokyo standard time" => Some("Asia/Tokyo"),
        "kst" | "korea standard time" => Some("Asia/Seoul"),
        "sgt" | "singapore standard time" => Some("Asia/Singapore"),
        "hkt" => Some("Asia/Hong_Kong"),
        "ist" | "india standard time" => Some("Asia/Kolkata"),
        "pst" | "pdt" | "pacific standard time" => Some("America/Los_Angeles"),
        "edt" | "eastern standard time" => Some("America/New_York"),
        "cdt" | "central standard time" => Some("America/Chicago"),
        "mdt" | "mountain standard time" => Some("America/Denver"),
        "gmt standard time" => Some("Europe/London"),
        "w. europe standard time" | "central european standard time" => Some("Europe/Berlin"),
        "aus eastern standard time" | "aest" => Some("Australia/Sydney"),
        "coordinated universal time" => Some("UTC"),
        _ => None,
    };

    alias
        .filter(|name| name.parse::<Tz>().is_ok())
        .map(str::to_string)
}

/// 校验 ORC 压缩分块头完整性，避免 orc-rust Decompressor 在截断流上调用 split_to panic
fn validate_orc_compressed_stream(bytes: &[u8]) -> bool {
    let mut pos = 0usize;
    while pos < bytes.len() {
        if bytes.len() - pos < 3 {
            return false;
        }
        let header = u32::from_le_bytes([bytes[pos], bytes[pos + 1], bytes[pos + 2], 0]);
        let block_len = (header >> 1) as usize;
        pos += 3;
        if bytes.len() - pos < block_len {
            return false;
        }
        pos += block_len;
    }
    true
}

/// 将修正后的 StripeFooter 字节封装回匹配文件压缩配置的 ORC 流格式
fn encode_orc_stripe_footer_bytes(encoded: &[u8], compression: Option<Compression>) -> Bytes {
    if compression.is_none() {
        return Bytes::copy_from_slice(encoded);
    }

    let mut out =
        Vec::with_capacity(encoded.len() + encoded.len().div_ceil(MAX_UNCOMPRESSED_ORC_BLOCK) * 3);
    for chunk in encoded.chunks(MAX_UNCOMPRESSED_ORC_BLOCK) {
        let header = ((chunk.len() as u32) << 1) | 1; // flag bit 1 = Original (未压缩分块)
        let hdr = header.to_le_bytes();
        out.extend_from_slice(&hdr[..3]);
        out.extend_from_slice(chunk);
    }
    Bytes::from(out)
}

/// 在字节进入 orc-rust 之前拦截并修正包含非 IANA writer_timezone 的 StripeFooter
struct StripeFooterSanitizer {
    compression: Option<Compression>,
    footer_ranges: HashSet<(u64, u64)>,
}

impl StripeFooterSanitizer {
    fn from_metadata(meta: &FileMetadata) -> Self {
        let footer_ranges = meta
            .stripe_metadatas()
            .iter()
            .map(|s| (s.footer_offset(), s.footer_length()))
            .collect();
        Self {
            compression: meta.compression(),
            footer_ranges,
        }
    }

    fn maybe_sanitize(&self, offset: u64, length: u64, raw: Bytes) -> Bytes {
        if !self.footer_ranges.contains(&(offset, length)) {
            return raw;
        }
        if self.compression.is_some() && !validate_orc_compressed_stream(&raw) {
            return raw;
        }

        let mut buf = Vec::new();
        if Decompressor::new(raw.clone(), self.compression, vec![])
            .read_to_end(&mut buf)
            .is_err()
        {
            return raw;
        }

        let Ok(mut footer) = StripeFooter::decode(buf.as_slice()) else {
            return raw;
        };

        let Some(tz) = footer.writer_timezone.as_deref() else {
            return raw;
        };
        if tz.parse::<Tz>().is_ok() {
            return raw;
        }

        let normalized = normalize_writer_timezone(tz);
        log::warn!(
            "Normalizing non-IANA ORC writer_timezone '{}' -> {:?}",
            tz,
            normalized
        );
        footer.writer_timezone = normalized;
        let encoded = footer.encode_to_vec();
        encode_orc_stripe_footer_bytes(&encoded, self.compression)
    }
}

/// 预校验 ORC 文件尾部 PostScript/长度/压缩分块，防止非 ORC 或损坏文件触发 orc-rust 切片 panic 或 OOM
fn validate_orc_tail_bytes(tail_bytes: &[u8], file_len: u64) -> std::io::Result<()> {
    if tail_bytes.is_empty() || file_len < 4 {
        return Err(IoError::new(
            ErrorKind::InvalidData,
            "Invalid ORC file: file size is too small",
        ));
    }

    let postscript_len = tail_bytes[tail_bytes.len() - 1] as u64;
    if postscript_len == 0 || (postscript_len as usize) >= tail_bytes.len() {
        return Err(IoError::new(
            ErrorKind::InvalidData,
            "Invalid ORC file: invalid postscript length",
        ));
    }

    let ps_end = tail_bytes.len() - 1;
    let ps_start = ps_end - postscript_len as usize;
    let postscript = PostScript::decode(&tail_bytes[ps_start..ps_end]).map_err(|e| {
        IoError::new(
            ErrorKind::InvalidData,
            format!("Invalid ORC file: failed to decode postscript: {}", e),
        )
    })?;

    match postscript.magic.as_deref() {
        Some("ORC") => {}
        Some(_) => {
            return Err(IoError::new(
                ErrorKind::InvalidData,
                "Invalid ORC file: missing ORC magic in postscript",
            ));
        }
        None => {
            if postscript.version.as_slice() != [0, 11] {
                return Err(IoError::new(
                    ErrorKind::InvalidData,
                    "Invalid ORC file: missing ORC magic in postscript",
                ));
            }
        }
    }

    let footer_length = postscript.footer_length.ok_or_else(|| {
        IoError::new(
            ErrorKind::InvalidData,
            "Invalid ORC file: missing footer length in postscript",
        )
    })?;
    let metadata_length = postscript.metadata_length.ok_or_else(|| {
        IoError::new(
            ErrorKind::InvalidData,
            "Invalid ORC file: missing metadata length in postscript",
        )
    })?;

    let total_tail = 1u64
        .checked_add(postscript_len)
        .and_then(|v| v.checked_add(footer_length))
        .and_then(|v| v.checked_add(metadata_length))
        .ok_or_else(|| {
            IoError::new(
                ErrorKind::InvalidData,
                "Invalid ORC file: tail section length overflow",
            )
        })?;
    if total_tail > file_len {
        return Err(IoError::new(
            ErrorKind::InvalidData,
            format!(
                "Invalid ORC file: declared tail size ({}) exceeds file size ({})",
                total_tail, file_len
            ),
        ));
    }

    if postscript.compression() != CompressionKind::None {
        if let Some(meta_plus_footer) = footer_length.checked_add(metadata_length) {
            if let Ok(meta_plus_footer_usize) = usize::try_from(meta_plus_footer) {
                if ps_start >= meta_plus_footer_usize {
                    let footer_start = ps_start - (footer_length as usize);
                    let metadata_start = footer_start - (metadata_length as usize);
                    if !validate_orc_compressed_stream(&tail_bytes[footer_start..ps_start])
                        || !validate_orc_compressed_stream(
                            &tail_bytes[metadata_start..footer_start],
                        )
                    {
                        return Err(IoError::new(
                            ErrorKind::InvalidData,
                            "Invalid ORC file: corrupted compressed footer or metadata stream",
                        ));
                    }
                }
            }
        }
    }

    Ok(())
}

/// 基于 StorageClient 的异步分块读取器，实现 orc_rust::reader::AsyncChunkReader
struct StorageAsyncChunkReader {
    client: Arc<dyn StorageClient>,
    path: String,
    cached_len: Option<u64>,
    sanitizer: Arc<OnceLock<StripeFooterSanitizer>>,
    tail_validated: Arc<AtomicBool>,
}

impl StorageAsyncChunkReader {
    fn new(client: Arc<dyn StorageClient>, path: String, cached_len: Option<u64>) -> Self {
        Self::new_with_sanitizer(client, path, cached_len, Arc::new(OnceLock::new()))
    }

    fn new_with_sanitizer(
        client: Arc<dyn StorageClient>,
        path: String,
        cached_len: Option<u64>,
        sanitizer: Arc<OnceLock<StripeFooterSanitizer>>,
    ) -> Self {
        Self {
            client,
            path,
            cached_len,
            sanitizer,
            tail_validated: Arc::new(AtomicBool::new(false)),
        }
    }
}

impl AsyncChunkReader for StorageAsyncChunkReader {
    fn len(&mut self) -> BoxFuture<'_, std::io::Result<u64>> {
        let cached = self.cached_len;
        let client = self.client.clone();
        let path = self.path.clone();
        Box::pin(async move {
            if let Some(len) = cached {
                return Ok(len);
            }
            let size = client
                .get_file_size(&path)
                .await
                .map_err(|e| IoError::other(e.to_string()))?;
            Ok(size)
        })
    }

    fn get_bytes(
        &mut self,
        offset_from_start: u64,
        length: u64,
    ) -> BoxFuture<'_, std::io::Result<Bytes>> {
        let client = self.client.clone();
        let path = self.path.clone();
        let cached_len = self.cached_len;
        let sanitizer = self.sanitizer.clone();
        let tail_validated = self.tail_validated.clone();
        Box::pin(async move {
            // 保护：避免 length == 0 时在 webdav_client 等实现里出现 start + length - 1 下溢
            if length == 0 {
                return Ok(Bytes::new());
            }

            let end = offset_from_start
                .checked_add(length)
                .ok_or_else(|| IoError::new(ErrorKind::UnexpectedEof, "ORC read range overflow"))?;
            if let Some(file_len) = cached_len {
                if end > file_len {
                    return Err(IoError::new(
                        ErrorKind::UnexpectedEof,
                        format!(
                            "Unexpected EOF while reading ORC range {}..{} (file size {})",
                            offset_from_start, end, file_len
                        ),
                    ));
                }
            }

            let mut data = client
                .read_file_range(&path, offset_from_start, length)
                .await
                .map_err(|e| IoError::other(e.to_string()))?;

            if (data.len() as u64) < length {
                return Err(IoError::new(
                    ErrorKind::UnexpectedEof,
                    format!(
                        "Unexpected EOF while reading ORC range {}..{}: expected {} bytes, got {}",
                        offset_from_start,
                        end,
                        length,
                        data.len()
                    ),
                ));
            }

            if (data.len() as u64) > length {
                data.truncate(length as usize);
            }

            if let Some(file_len) = cached_len {
                if end == file_len && !tail_validated.load(Ordering::Relaxed) {
                    validate_orc_tail_bytes(&data, file_len)?;
                    tail_validated.store(true, Ordering::Relaxed);
                }
            }

            let raw = Bytes::from(data);
            if let Some(s) = sanitizer.get() {
                return Ok(s.maybe_sanitize(offset_from_start, length, raw));
            }

            Ok(raw)
        })
    }
}

/// 带尾部校验与 StripeFooter 时区修正的内存分块读取器
struct SanitizingBytesReader {
    data: Bytes,
    sanitizer: Arc<OnceLock<StripeFooterSanitizer>>,
    tail_validated: Arc<AtomicBool>,
}

impl SanitizingBytesReader {
    fn new(data: Bytes, sanitizer: Arc<OnceLock<StripeFooterSanitizer>>) -> Self {
        Self {
            data,
            sanitizer,
            tail_validated: Arc::new(AtomicBool::new(false)),
        }
    }
}

impl ChunkReader for SanitizingBytesReader {
    type T = bytes::buf::Reader<Bytes>;

    fn len(&self) -> u64 {
        self.data.len() as u64
    }

    fn get_read(&self, offset_from_start: u64) -> std::io::Result<Self::T> {
        let start = usize::try_from(offset_from_start)
            .map_err(|_| IoError::new(ErrorKind::UnexpectedEof, "ORC read offset overflow"))?;
        if start > self.data.len() {
            return Err(IoError::new(
                ErrorKind::UnexpectedEof,
                format!(
                    "Unexpected EOF while reading ORC at offset {} (file size {})",
                    offset_from_start,
                    self.data.len()
                ),
            ));
        }
        Ok(self.data.slice(start..).reader())
    }

    fn get_bytes(&self, offset_from_start: u64, length: u64) -> std::io::Result<Bytes> {
        if length == 0 {
            return Ok(Bytes::new());
        }
        let file_len = self.data.len() as u64;
        let end = offset_from_start
            .checked_add(length)
            .ok_or_else(|| IoError::new(ErrorKind::UnexpectedEof, "ORC read range overflow"))?;
        if end > file_len {
            return Err(IoError::new(
                ErrorKind::UnexpectedEof,
                format!(
                    "Unexpected EOF while reading ORC range {}..{} (file size {})",
                    offset_from_start, end, file_len
                ),
            ));
        }
        let raw = self.data.slice(offset_from_start as usize..end as usize);
        if end == file_len && !self.tail_validated.load(Ordering::Relaxed) {
            validate_orc_tail_bytes(&raw, file_len)?;
            self.tail_validated.store(true, Ordering::Relaxed);
        }
        if let Some(s) = self.sanitizer.get() {
            return Ok(s.maybe_sanitize(offset_from_start, length, raw));
        }
        Ok(raw)
    }
}

/// 将 ORC DataType 格式化为紧凑的单行 Hive/ORC SQL 类型名
fn format_orc_type(dt: &OrcDataType) -> String {
    match dt {
        OrcDataType::Boolean { .. } => "boolean".to_string(),
        OrcDataType::Byte { .. } => "tinyint".to_string(),
        OrcDataType::Short { .. } => "smallint".to_string(),
        OrcDataType::Int { .. } => "int".to_string(),
        OrcDataType::Long { .. } => "bigint".to_string(),
        OrcDataType::Float { .. } => "float".to_string(),
        OrcDataType::Double { .. } => "double".to_string(),
        OrcDataType::String { .. } => "string".to_string(),
        OrcDataType::Varchar { max_length, .. } => format!("varchar({})", max_length),
        OrcDataType::Char { max_length, .. } => format!("char({})", max_length),
        OrcDataType::Binary { .. } => "binary".to_string(),
        OrcDataType::Decimal {
            precision, scale, ..
        } => format!("decimal({},{})", precision, scale),
        OrcDataType::Date { .. } => "date".to_string(),
        OrcDataType::Timestamp { .. } => "timestamp".to_string(),
        OrcDataType::TimestampWithLocalTimezone { .. } => {
            "timestamp with local time zone".to_string()
        }
        OrcDataType::Struct { children, .. } => {
            let fields: Vec<String> = children
                .iter()
                .map(|c| format!("{}:{}", c.name(), format_orc_type(c.data_type())))
                .collect();
            format!("struct<{}>", fields.join(","))
        }
        OrcDataType::List { child, .. } => format!("array<{}>", format_orc_type(child)),
        OrcDataType::Map { key, value, .. } => {
            format!("map<{},{}>", format_orc_type(key), format_orc_type(value))
        }
        OrcDataType::Union { variants, .. } => {
            let items: Vec<String> = variants.iter().map(format_orc_type).collect();
            format!("uniontype<{}>", items.join(","))
        }
    }
}

/// 提取 ORC 逻辑类型标识
fn format_orc_logical_type(dt: &OrcDataType) -> Option<String> {
    match dt {
        OrcDataType::Date { .. } => Some("DATE".to_string()),
        OrcDataType::Timestamp { .. } => Some("TIMESTAMP".to_string()),
        OrcDataType::TimestampWithLocalTimezone { .. } => Some("TIMESTAMP_INSTANT".to_string()),
        OrcDataType::Decimal {
            precision, scale, ..
        } => Some(format!("DECIMAL({},{})", precision, scale)),
        OrcDataType::Varchar { max_length, .. } => Some(format!("VARCHAR({})", max_length)),
        OrcDataType::Char { max_length, .. } => Some(format!("CHAR({})", max_length)),
        _ => None,
    }
}

/// 从 FileMetadata 提取对外返回的 OrcMetadata
fn extract_orc_metadata(meta: &FileMetadata, file_size: u64) -> OrcMetadata {
    let columns: Vec<OrcColumn> = meta
        .root_data_type()
        .children()
        .iter()
        .map(|col| {
            let dt = col.data_type();
            OrcColumn {
                name: col.name().to_string(),
                type_name: format_orc_type(dt),
                logical_type: format_orc_logical_type(dt),
            }
        })
        .collect();

    let compression = meta
        .compression()
        .map(|c| c.compression_type().to_string().to_uppercase())
        .or_else(|| Some("NONE".to_string()));

    OrcMetadata {
        num_rows: meta.number_of_rows().to_string(),
        num_columns: columns.len() as u32,
        columns,
        file_size: file_size.to_string(),
        compression,
        stripe_count: meta.stripe_metadatas().len() as u32,
    }
}

/// 计算覆盖 [offset, offset + limit) 的 stripe 字节范围及在首个相交 stripe 内的起始行偏移
///
/// 使用 stripe 级别裁剪而非 orc-rust 0.8.0 的 RowSelection：
/// 1) 避免 RowSelection 在多 stripe 下耗尽后停止过滤后续 stripe 的问题
/// 2) 配合 with_file_byte_range 直接跳过不相关的 stripe，避免多余的磁盘/网络 I/O
fn compute_stripe_slice(
    stripes: &[StripeMetadata],
    offset: u64,
    limit: u64,
) -> Option<(Option<Range<usize>>, u64)> {
    if limit == 0 || stripes.is_empty() {
        return None;
    }

    let end_row = offset.saturating_add(limit);
    let mut cum_rows: u64 = 0;
    let mut first_stripe_start_row: Option<u64> = None;
    let mut first_byte_offset: Option<u64> = None;
    let mut last_byte_offset: Option<u64> = None;

    for stripe in stripes {
        let n = stripe.number_of_rows();
        let stripe_start = cum_rows;
        let stripe_end = cum_rows.saturating_add(n);
        cum_rows = stripe_end;

        if n > 0 && stripe_end > offset && stripe_start < end_row {
            let s_offset = stripe.offset();
            if first_stripe_start_row.is_none() {
                first_stripe_start_row = Some(stripe_start);
                first_byte_offset = Some(s_offset);
                last_byte_offset = Some(s_offset);
            } else {
                first_byte_offset = first_byte_offset.map(|cur| cur.min(s_offset));
                last_byte_offset = last_byte_offset.map(|cur| cur.max(s_offset));
            }
        }
    }

    let start_row = first_stripe_start_row?;
    let first_off = first_byte_offset?;
    let last_off = last_byte_offset?;

    let byte_range = usize::try_from(first_off).ok().zip(
        last_off
            .checked_add(1)
            .and_then(|e| usize::try_from(e).ok()),
    );
    let byte_range = byte_range.map(|(s, e)| s..e);

    Some((byte_range, offset.saturating_sub(start_row)))
}

fn format_non_finite(v: f64) -> String {
    if v.is_nan() {
        "NaN".to_string()
    } else if v.is_sign_positive() {
        "Infinity".to_string()
    } else {
        "-Infinity".to_string()
    }
}

fn map_key_to_string(key_array: &dyn Array, row: usize) -> String {
    match arrow_value_to_json(key_array, row) {
        Value::String(s) => s,
        other => other.to_string(),
    }
}

/// 将 Arrow 数组指定行的值转换为保留原始类型的 serde_json::Value
fn arrow_value_to_json(array: &dyn Array, row: usize) -> Value {
    if array.is_null(row) {
        return Value::Null;
    }

    match array.data_type() {
        ArrowDataType::Boolean => array
            .as_any()
            .downcast_ref::<BooleanArray>()
            .map(|a| Value::Bool(a.value(row)))
            .unwrap_or(Value::Null),
        ArrowDataType::Int8 => array
            .as_any()
            .downcast_ref::<Int8Array>()
            .map(|a| Value::Number(Number::from(a.value(row))))
            .unwrap_or(Value::Null),
        ArrowDataType::Int16 => array
            .as_any()
            .downcast_ref::<Int16Array>()
            .map(|a| Value::Number(Number::from(a.value(row))))
            .unwrap_or(Value::Null),
        ArrowDataType::Int32 => array
            .as_any()
            .downcast_ref::<Int32Array>()
            .map(|a| Value::Number(Number::from(a.value(row))))
            .unwrap_or(Value::Null),
        ArrowDataType::UInt8 => array
            .as_any()
            .downcast_ref::<UInt8Array>()
            .map(|a| Value::Number(Number::from(a.value(row))))
            .unwrap_or(Value::Null),
        ArrowDataType::UInt16 => array
            .as_any()
            .downcast_ref::<UInt16Array>()
            .map(|a| Value::Number(Number::from(a.value(row))))
            .unwrap_or(Value::Null),
        ArrowDataType::UInt32 => array
            .as_any()
            .downcast_ref::<UInt32Array>()
            .map(|a| Value::Number(Number::from(a.value(row))))
            .unwrap_or(Value::Null),
        ArrowDataType::Int64 => array
            .as_any()
            .downcast_ref::<Int64Array>()
            .map(|a| {
                let v = a.value(row);
                if (-MAX_SAFE_JS_INT..=MAX_SAFE_JS_INT).contains(&v) {
                    Value::Number(Number::from(v))
                } else {
                    Value::String(v.to_string())
                }
            })
            .unwrap_or(Value::Null),
        ArrowDataType::UInt64 => array
            .as_any()
            .downcast_ref::<UInt64Array>()
            .map(|a| {
                let v = a.value(row);
                if v <= MAX_SAFE_JS_INT as u64 {
                    Value::Number(Number::from(v))
                } else {
                    Value::String(v.to_string())
                }
            })
            .unwrap_or(Value::Null),
        ArrowDataType::Float32 => array
            .as_any()
            .downcast_ref::<Float32Array>()
            .map(|a| {
                let v = a.value(row) as f64;
                Number::from_f64(v)
                    .map(Value::Number)
                    .unwrap_or_else(|| Value::String(format_non_finite(v)))
            })
            .unwrap_or(Value::Null),
        ArrowDataType::Float64 => array
            .as_any()
            .downcast_ref::<Float64Array>()
            .map(|a| {
                let v = a.value(row);
                Number::from_f64(v)
                    .map(Value::Number)
                    .unwrap_or_else(|| Value::String(format_non_finite(v)))
            })
            .unwrap_or(Value::Null),
        ArrowDataType::Utf8 => array
            .as_any()
            .downcast_ref::<StringArray>()
            .map(|a| Value::String(a.value(row).to_string()))
            .unwrap_or(Value::Null),
        ArrowDataType::LargeUtf8 => array
            .as_any()
            .downcast_ref::<LargeStringArray>()
            .map(|a| Value::String(a.value(row).to_string()))
            .unwrap_or(Value::Null),
        ArrowDataType::Utf8View => array
            .as_any()
            .downcast_ref::<StringViewArray>()
            .map(|a| Value::String(a.value(row).to_string()))
            .unwrap_or(Value::Null),
        ArrowDataType::Binary => array
            .as_any()
            .downcast_ref::<BinaryArray>()
            .map(|a| Value::String(format!("0x{}", hex::encode(a.value(row)))))
            .unwrap_or(Value::Null),
        ArrowDataType::LargeBinary => array
            .as_any()
            .downcast_ref::<LargeBinaryArray>()
            .map(|a| Value::String(format!("0x{}", hex::encode(a.value(row)))))
            .unwrap_or(Value::Null),
        ArrowDataType::FixedSizeBinary(_) => array
            .as_any()
            .downcast_ref::<FixedSizeBinaryArray>()
            .map(|a| Value::String(format!("0x{}", hex::encode(a.value(row)))))
            .unwrap_or(Value::Null),
        ArrowDataType::BinaryView => array
            .as_any()
            .downcast_ref::<BinaryViewArray>()
            .map(|a| Value::String(format!("0x{}", hex::encode(a.value(row)))))
            .unwrap_or(Value::Null),
        ArrowDataType::Struct(fields) => {
            if let Some(struct_arr) = array.as_any().downcast_ref::<StructArray>() {
                let mut obj = Map::with_capacity(fields.len());
                for (col_idx, field) in fields.iter().enumerate() {
                    let col = struct_arr.column(col_idx);
                    obj.insert(field.name().clone(), arrow_value_to_json(col.as_ref(), row));
                }
                Value::Object(obj)
            } else {
                Value::Null
            }
        }
        ArrowDataType::List(_) => {
            if let Some(list_arr) = array.as_any().downcast_ref::<ListArray>() {
                let values = list_arr.value(row);
                let items = (0..values.len())
                    .map(|i| arrow_value_to_json(values.as_ref(), i))
                    .collect();
                Value::Array(items)
            } else {
                Value::Null
            }
        }
        ArrowDataType::LargeList(_) => {
            if let Some(list_arr) = array.as_any().downcast_ref::<LargeListArray>() {
                let values = list_arr.value(row);
                let items = (0..values.len())
                    .map(|i| arrow_value_to_json(values.as_ref(), i))
                    .collect();
                Value::Array(items)
            } else {
                Value::Null
            }
        }
        ArrowDataType::FixedSizeList(_, _) => {
            if let Some(list_arr) = array.as_any().downcast_ref::<FixedSizeListArray>() {
                let values = list_arr.value(row);
                let items = (0..values.len())
                    .map(|i| arrow_value_to_json(values.as_ref(), i))
                    .collect();
                Value::Array(items)
            } else {
                Value::Null
            }
        }
        ArrowDataType::Map(_, _) => {
            if let Some(map_arr) = array.as_any().downcast_ref::<MapArray>() {
                let entries = map_arr.value(row);
                let keys = entries.column(0);
                let vals = entries.column(1);
                let mut obj = Map::with_capacity(entries.len());
                for i in 0..entries.len() {
                    let k = map_key_to_string(keys.as_ref(), i);
                    let v = arrow_value_to_json(vals.as_ref(), i);
                    obj.insert(k, v);
                }
                Value::Object(obj)
            } else {
                Value::Null
            }
        }
        ArrowDataType::Union(_, _) => {
            if let Some(union_arr) = array.as_any().downcast_ref::<UnionArray>() {
                let type_id = union_arr.type_id(row);
                let value_offset = union_arr.value_offset(row);
                let child = union_arr.child(type_id);
                arrow_value_to_json(child.as_ref(), value_offset)
            } else {
                Value::Null
            }
        }
        _ => array_value_to_string(array, row)
            .map(Value::String)
            .unwrap_or(Value::Null),
    }
}

/// 将 RecordBatch 中符合分页窗口的行追加到 rows
fn append_batch_rows(
    batch: &RecordBatch,
    rows: &mut Vec<Map<String, Value>>,
    rows_to_skip: &mut u64,
    rows_remaining: &mut u64,
) {
    let num_rows = batch.num_rows();
    if num_rows == 0 || *rows_remaining == 0 {
        return;
    }

    if *rows_to_skip >= num_rows as u64 {
        *rows_to_skip -= num_rows as u64;
        return;
    }

    let start_in_batch = *rows_to_skip as usize;
    *rows_to_skip = 0;

    let available = (num_rows - start_in_batch) as u64;
    let take = available.min(*rows_remaining) as usize;
    let end_in_batch = start_in_batch + take;

    let schema = batch.schema();
    let num_cols = batch.num_columns();
    rows.reserve(take);

    for row_idx in start_in_batch..end_in_batch {
        let mut obj = Map::with_capacity(num_cols);
        for col_idx in 0..num_cols {
            let field_name = schema.field(col_idx).name();
            let col_array = batch.column(col_idx);
            obj.insert(
                field_name.clone(),
                arrow_value_to_json(col_array.as_ref(), row_idx),
            );
        }
        rows.push(obj);
    }

    *rows_remaining -= take as u64;
}

fn is_timestamp_overflow_error(err_msg: &str) -> bool {
    let lower = err_msg.to_lowercase();
    lower.contains("overflow") && !lower.contains("batch size")
}

fn parse_u64_param(value: &str, name: &str) -> Result<u64, String> {
    value
        .parse::<u64>()
        .map_err(|e| format!("Invalid {} parameter '{}': {}", name, value, e))
}

fn validate_orc_magic(bytes: &[u8]) -> Result<(), String> {
    if bytes.len() < 4 || &bytes[..3] != b"ORC" {
        return Err("Invalid ORC file: missing ORC magic header or file is too small".to_string());
    }
    Ok(())
}

fn empty_page() -> Result<OrcDataPage, String> {
    Ok(OrcDataPage {
        rows_json: "[]".to_string(),
        row_count: 0,
    })
}

async fn read_orc_data_async_with_precision(
    client: Arc<dyn StorageClient>,
    path: String,
    file_size: u64,
    offset: u64,
    limit: u64,
    precision: TimestampPrecision,
) -> Result<OrcDataPage, String> {
    let sanitizer = Arc::new(OnceLock::new());
    let reader = StorageAsyncChunkReader::new_with_sanitizer(
        client,
        path,
        Some(file_size),
        sanitizer.clone(),
    );
    let builder = ArrowReaderBuilder::try_new_async(reader)
        .await
        .map_err(|e| format!("Failed to read ORC metadata: {}", e))?;
    let _ = sanitizer.set(StripeFooterSanitizer::from_metadata(
        builder.file_metadata(),
    ));

    let Some((byte_range, local_offset)) =
        compute_stripe_slice(builder.file_metadata().stripe_metadatas(), offset, limit)
    else {
        return empty_page();
    };

    let batch_size = (limit as usize).clamp(256, 4096);
    let mut builder = builder
        .with_batch_size(batch_size)
        .with_timestamp_precision(precision);
    if let Some(range) = byte_range {
        builder = builder.with_file_byte_range(range);
    }

    let mut stream = builder.build_async();
    let mut rows = Vec::new();
    let mut rows_to_skip = local_offset;
    let mut rows_remaining = limit;

    while let Some(batch_res) = stream.next().await {
        let batch = batch_res.map_err(|e| format!("Failed to read ORC batch: {}", e))?;
        append_batch_rows(&batch, &mut rows, &mut rows_to_skip, &mut rows_remaining);
        if rows_remaining == 0 {
            break;
        }
    }

    let row_count = rows.len() as u32;
    let rows_json =
        serde_json::to_string(&rows).map_err(|e| format!("Failed to serialize ORC rows: {}", e))?;

    Ok(OrcDataPage {
        rows_json,
        row_count,
    })
}

async fn read_orc_data_with_client(
    client: Arc<dyn StorageClient>,
    path: String,
    offset: u64,
    limit: u64,
) -> Result<OrcDataPage, String> {
    if limit == 0 {
        return empty_page();
    }

    let file_size = client
        .get_file_size(&path)
        .await
        .map_err(|e| format!("Failed to get ORC file size: {}", e))?;
    if file_size < 4 {
        return Err("Invalid ORC file: file size is too small".to_string());
    }

    match read_orc_data_async_with_precision(
        client.clone(),
        path.clone(),
        file_size,
        offset,
        limit,
        TimestampPrecision::Nanosecond,
    )
    .await
    {
        Ok(page) => Ok(page),
        Err(err) if is_timestamp_overflow_error(&err) => {
            log::warn!(
                "ORC timestamp overflow in nanosecond precision for {}, retrying with microsecond precision",
                path
            );
            read_orc_data_async_with_precision(
                client,
                path,
                file_size,
                offset,
                limit,
                TimestampPrecision::Microsecond,
            )
            .await
        }
        Err(err) => Err(err),
    }
}

fn read_orc_data_slice_with_precision(
    bytes: Bytes,
    offset: u64,
    limit: u64,
    precision: TimestampPrecision,
) -> Result<OrcDataPage, String> {
    let sanitizer = Arc::new(OnceLock::new());
    let reader = SanitizingBytesReader::new(bytes, sanitizer.clone());
    let builder = ArrowReaderBuilder::try_new(reader)
        .map_err(|e| format!("Failed to parse ORC file: {}", e))?;
    let _ = sanitizer.set(StripeFooterSanitizer::from_metadata(
        builder.file_metadata(),
    ));

    let Some((byte_range, local_offset)) =
        compute_stripe_slice(builder.file_metadata().stripe_metadatas(), offset, limit)
    else {
        return empty_page();
    };

    let batch_size = (limit as usize).clamp(256, 4096);
    let mut builder = builder
        .with_batch_size(batch_size)
        .with_timestamp_precision(precision);
    if let Some(range) = byte_range {
        builder = builder.with_file_byte_range(range);
    }

    let reader = builder.build();
    let mut rows = Vec::new();
    let mut rows_to_skip = local_offset;
    let mut rows_remaining = limit;

    for batch_res in reader {
        let batch = batch_res.map_err(|e| format!("Failed to read ORC batch: {}", e))?;
        append_batch_rows(&batch, &mut rows, &mut rows_to_skip, &mut rows_remaining);
        if rows_remaining == 0 {
            break;
        }
    }

    let row_count = rows.len() as u32;
    let rows_json =
        serde_json::to_string(&rows).map_err(|e| format!("Failed to serialize ORC rows: {}", e))?;

    Ok(OrcDataPage {
        rows_json,
        row_count,
    })
}

fn read_orc_data_from_slice(bytes: Bytes, offset: u64, limit: u64) -> Result<OrcDataPage, String> {
    validate_orc_magic(&bytes)?;
    if limit == 0 {
        return empty_page();
    }

    match read_orc_data_slice_with_precision(
        bytes.clone(),
        offset,
        limit,
        TimestampPrecision::Nanosecond,
    ) {
        Ok(page) => Ok(page),
        Err(err) if is_timestamp_overflow_error(&err) => {
            log::warn!(
                "ORC timestamp overflow in nanosecond precision, retrying with microsecond precision"
            );
            read_orc_data_slice_with_precision(
                bytes,
                offset,
                limit,
                TimestampPrecision::Microsecond,
            )
        }
        Err(err) => Err(err),
    }
}

fn read_orc_metadata_from_slice(bytes: Bytes) -> Result<OrcMetadata, String> {
    validate_orc_magic(&bytes)?;
    let file_size = bytes.len() as u64;
    let reader = SanitizingBytesReader::new(bytes, Arc::new(OnceLock::new()));
    let builder = ArrowReaderBuilder::try_new(reader)
        .map_err(|e| format!("Failed to parse ORC metadata: {}", e))?;
    Ok(extract_orc_metadata(builder.file_metadata(), file_size))
}

async fn read_orc_metadata_with_client(
    client: Arc<dyn StorageClient>,
    path: String,
) -> Result<OrcMetadata, String> {
    let file_size = client
        .get_file_size(&path)
        .await
        .map_err(|e| format!("Failed to get ORC file size: {}", e))?;
    if file_size < 4 {
        return Err("Invalid ORC file: file size is too small".to_string());
    }

    let reader = StorageAsyncChunkReader::new(client, path, Some(file_size));
    let builder = ArrowReaderBuilder::try_new_async(reader)
        .await
        .map_err(|e| format!("Failed to read ORC metadata: {}", e))?;

    Ok(extract_orc_metadata(builder.file_metadata(), file_size))
}

fn format_panic_payload(payload: Box<dyn Any + Send>) -> String {
    if let Some(msg) = payload.downcast_ref::<&str>() {
        (*msg).to_string()
    } else if let Some(msg) = payload.downcast_ref::<String>() {
        msg.clone()
    } else {
        "unknown panic".to_string()
    }
}

async fn run_orc_async_isolated<T, F>(fut: F) -> Result<T, String>
where
    T: Send + 'static,
    F: std::future::Future<Output = Result<T, String>> + Send + 'static,
{
    match tokio::spawn(fut).await {
        Ok(res) => res,
        Err(join_err) => {
            if join_err.is_panic() {
                let msg = format_panic_payload(join_err.into_panic());
                log::error!("ORC async task panicked: {}", msg);
                Err(format!(
                    "Failed to parse ORC file (internal parser error: {})",
                    msg
                ))
            } else {
                Err(format!("ORC read task failed: {}", join_err))
            }
        }
    }
}

async fn run_orc_blocking_isolated<T, F>(f: F) -> Result<T, String>
where
    T: Send + 'static,
    F: FnOnce() -> Result<T, String> + Send + 'static,
{
    match tokio::task::spawn_blocking(f).await {
        Ok(res) => res,
        Err(join_err) => {
            if join_err.is_panic() {
                let msg = format_panic_payload(join_err.into_panic());
                log::error!("ORC blocking task panicked: {}", msg);
                Err(format!(
                    "Failed to parse ORC file (internal parser error: {})",
                    msg
                ))
            } else {
                Err(format!("ORC parse task failed: {}", join_err))
            }
        }
    }
}

async fn get_current_storage_client() -> Result<Arc<dyn StorageClient>, String> {
    let manager_arc = get_storage_manager().await;
    let manager = manager_arc.read().await;
    let client = manager
        .get_current_client()
        .ok_or_else(|| "No storage client available".to_string())?;
    drop(manager);
    Ok(client)
}

/// 获取 ORC 文件元数据（流式读取尾部/footer）
#[tauri::command]
#[specta::specta]
pub async fn orc_get_metadata(url: String, _filename: String) -> Result<OrcMetadata, String> {
    let client = get_current_storage_client().await?;
    let resolved_path = ProtocolHandler::extract_relative_path(&url, client.as_ref());
    run_orc_async_isolated(read_orc_metadata_with_client(client, resolved_path)).await
}

/// 分页读取 ORC 文件数据（基于 stripe 范围裁剪按需加载）
#[tauri::command]
#[specta::specta]
pub async fn orc_get_data(
    url: String,
    _filename: String,
    offset: String,
    limit: String,
) -> Result<OrcDataPage, String> {
    let offset_num = parse_u64_param(&offset, "offset")?;
    let limit_num = parse_u64_param(&limit, "limit")?;
    let client = get_current_storage_client().await?;
    let resolved_path = ProtocolHandler::extract_relative_path(&url, client.as_ref());

    run_orc_async_isolated(read_orc_data_with_client(
        client,
        resolved_path,
        offset_num,
        limit_num,
    ))
    .await
}

/// 从 base64 编码的内存字节解析 ORC 文件元数据（用于压缩包内预览）
#[tauri::command]
#[specta::specta]
pub async fn orc_get_metadata_from_bytes(data_base64: String) -> Result<OrcMetadata, String> {
    run_orc_blocking_isolated(move || {
        let bytes = base64::engine::general_purpose::STANDARD
            .decode(&data_base64)
            .map_err(|e| format!("Failed to decode base64 ORC data: {}", e))?;
        read_orc_metadata_from_slice(Bytes::from(bytes))
    })
    .await
}

/// 从 base64 编码的内存字节分页读取 ORC 文件数据（用于压缩包内预览）
#[tauri::command]
#[specta::specta]
pub async fn orc_get_data_from_bytes(
    data_base64: String,
    offset: String,
    limit: String,
) -> Result<OrcDataPage, String> {
    let offset_num = parse_u64_param(&offset, "offset")?;
    let limit_num = parse_u64_param(&limit, "limit")?;
    run_orc_blocking_isolated(move || {
        let bytes = base64::engine::general_purpose::STANDARD
            .decode(&data_base64)
            .map_err(|e| format!("Failed to decode base64 ORC data: {}", e))?;
        read_orc_data_from_slice(Bytes::from(bytes), offset_num, limit_num)
    })
    .await
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::traits::{
        ConnectionConfig, DirectoryResult, ListOptions, ProgressCallback, StorageError,
    };
    use arrow::array::{
        Date32Array, Decimal128Array, MapBuilder, StringBuilder, TimestampNanosecondArray,
    };
    use arrow::buffer::{NullBuffer, OffsetBuffer, ScalarBuffer};
    use arrow::datatypes::{Field, Fields, Schema, UnionFields};
    use async_trait::async_trait;
    use orc_rust::ArrowWriterBuilder;
    use std::path::Path;
    use std::sync::Mutex;

    fn build_multi_stripe_orc() -> Bytes {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", ArrowDataType::Int64, false),
            Field::new("name", ArrowDataType::Utf8, true),
            Field::new("score", ArrowDataType::Float64, true),
            Field::new("active", ArrowDataType::Boolean, true),
            Field::new("payload", ArrowDataType::Binary, true),
        ]));

        let mut buf = Vec::new();
        let mut writer = ArrowWriterBuilder::new(&mut buf, schema.clone())
            .with_batch_size(10)
            .try_build()
            .expect("create orc writer");

        // 3 stripes: [0..4], [4..9], [9..12]
        let stripe_ranges: [(i64, i64); 3] = [(0, 4), (4, 9), (9, 12)];
        for (start, end) in stripe_ranges {
            let ids: Vec<i64> = (start..end).collect();
            let names: Vec<Option<String>> = (start..end)
                .map(|i| {
                    if i % 3 == 0 {
                        None
                    } else {
                        Some(format!("row_{}", i))
                    }
                })
                .collect();
            let scores: Vec<Option<f64>> = (start..end)
                .map(|i| match i {
                    1 => Some(f64::NAN),
                    2 => Some(f64::INFINITY),
                    5 => Some(f64::NEG_INFINITY),
                    7 => None,
                    _ => Some(i as f64 * 1.5),
                })
                .collect();
            let actives: Vec<Option<bool>> = (start..end)
                .map(|i| if i == 4 { None } else { Some(i % 2 == 0) })
                .collect();
            let payloads: Vec<Option<Vec<u8>>> = (start..end)
                .map(|i| {
                    if i == 0 {
                        None
                    } else {
                        Some(vec![i as u8, 0xAB])
                    }
                })
                .collect();

            let batch = RecordBatch::try_new(
                schema.clone(),
                vec![
                    Arc::new(Int64Array::from(ids)),
                    Arc::new(StringArray::from(names)),
                    Arc::new(Float64Array::from(scores)),
                    Arc::new(BooleanArray::from(actives)),
                    Arc::new(BinaryArray::from_opt_vec(
                        payloads.iter().map(|p| p.as_deref()).collect(),
                    )),
                ],
            )
            .expect("create batch");

            writer.write(&batch).expect("write batch");
            writer.flush_stripe().expect("flush stripe");
        }

        writer.close().expect("close writer");
        Bytes::from(buf)
    }

    fn build_empty_orc() -> Bytes {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", ArrowDataType::Int32, false),
            Field::new("label", ArrowDataType::Utf8, true),
        ]));
        let mut buf = Vec::new();
        let writer = ArrowWriterBuilder::new(&mut buf, schema)
            .try_build()
            .expect("create empty orc writer");
        writer.close().expect("close empty writer");
        Bytes::from(buf)
    }

    fn parse_rows(page: &OrcDataPage) -> Vec<Value> {
        let rows: Vec<Value> = serde_json::from_str(&page.rows_json).expect("valid rows_json");
        assert_eq!(rows.len() as u32, page.row_count);
        rows
    }

    struct MockStorageClient {
        data: Bytes,
        range_calls: Arc<Mutex<Vec<(u64, u64)>>>,
    }

    impl MockStorageClient {
        fn new(data: Bytes) -> Self {
            Self {
                data,
                range_calls: Arc::new(Mutex::new(Vec::new())),
            }
        }
    }

    #[async_trait]
    impl StorageClient for MockStorageClient {
        async fn connect(&mut self, _config: &ConnectionConfig) -> Result<(), StorageError> {
            Ok(())
        }

        async fn is_connected(&self) -> bool {
            true
        }

        async fn list_directory(
            &self,
            _path: &str,
            _options: Option<&ListOptions>,
        ) -> Result<DirectoryResult, StorageError> {
            Err(StorageError::UnsupportedProtocol("mock".to_string()))
        }

        async fn read_file_range(
            &self,
            _path: &str,
            start: u64,
            length: u64,
        ) -> Result<Vec<u8>, StorageError> {
            self.range_calls.lock().unwrap().push((start, length));
            let s = start as usize;
            let e = s.saturating_add(length as usize).min(self.data.len());
            if s >= self.data.len() {
                return Ok(Vec::new());
            }
            Ok(self.data[s..e].to_vec())
        }

        async fn read_full_file(&self, _path: &str) -> Result<Vec<u8>, StorageError> {
            Ok(self.data.to_vec())
        }

        async fn get_file_size(&self, _path: &str) -> Result<u64, StorageError> {
            Ok(self.data.len() as u64)
        }

        async fn download_file(
            &self,
            _path: &str,
            _save_path: &Path,
            _progress_callback: Option<ProgressCallback>,
            _cancel_rx: Option<&mut tokio::sync::broadcast::Receiver<()>>,
        ) -> Result<(), StorageError> {
            Err(StorageError::UnsupportedProtocol("mock".to_string()))
        }

        fn validate_config(&self, _config: &ConnectionConfig) -> Result<(), StorageError> {
            Ok(())
        }
    }

    #[test]
    fn test_metadata_extraction() {
        let bytes = build_multi_stripe_orc();
        let expected_size = bytes.len() as u64;
        let meta = read_orc_metadata_from_slice(bytes).expect("parse metadata");

        assert_eq!(meta.num_rows, "12");
        assert_eq!(meta.num_columns, 5);
        assert_eq!(meta.stripe_count, 3);
        assert_eq!(meta.file_size, expected_size.to_string());
        assert_eq!(meta.compression.as_deref(), Some("NONE"));
        assert_eq!(meta.columns[0].name, "id");
        assert_eq!(meta.columns[0].type_name, "bigint");
        assert_eq!(meta.columns[1].type_name, "string");
        assert_eq!(meta.columns[2].type_name, "double");
        assert_eq!(meta.columns[3].type_name, "boolean");
        assert_eq!(meta.columns[4].type_name, "binary");
    }

    #[test]
    fn test_multi_stripe_pagination() {
        let bytes = build_multi_stripe_orc();

        // Start of stripe 0
        let p0 = read_orc_data_from_slice(bytes.clone(), 0, 2).unwrap();
        let r0 = parse_rows(&p0);
        assert_eq!(r0.len(), 2);
        assert_eq!(r0[0]["id"], 0);
        assert!(r0[0]["name"].is_null());
        assert!(r0[0]["payload"].is_null());
        assert_eq!(r0[0]["active"], true);
        assert_eq!(r0[1]["id"], 1);
        assert_eq!(r0[1]["name"], "row_1");
        assert_eq!(r0[1]["score"], "NaN");
        assert_eq!(r0[1]["payload"], "0x01ab");

        // Middle of stripe 0
        let p1 = read_orc_data_from_slice(bytes.clone(), 2, 1).unwrap();
        let r1 = parse_rows(&p1);
        assert_eq!(r1.len(), 1);
        assert_eq!(r1[0]["id"], 2);
        assert_eq!(r1[0]["score"], "Infinity");

        // Cross stripe 0 -> stripe 1 -> stripe 2
        let p2 = read_orc_data_from_slice(bytes.clone(), 3, 7).unwrap();
        let r2 = parse_rows(&p2);
        let ids: Vec<i64> = r2.iter().map(|v| v["id"].as_i64().unwrap()).collect();
        assert_eq!(ids, vec![3, 4, 5, 6, 7, 8, 9]);
        assert!(r2[1]["active"].is_null()); // id == 4
        assert_eq!(r2[2]["score"], "-Infinity"); // id == 5
        assert!(r2[4]["score"].is_null()); // id == 7

        // Exact end
        let p3 = read_orc_data_from_slice(bytes.clone(), 10, 10).unwrap();
        let r3 = parse_rows(&p3);
        let ids: Vec<i64> = r3.iter().map(|v| v["id"].as_i64().unwrap()).collect();
        assert_eq!(ids, vec![10, 11]);

        // Past end
        let p4 = read_orc_data_from_slice(bytes.clone(), 12, 5).unwrap();
        assert_eq!(p4.row_count, 0);
        assert_eq!(p4.rows_json, "[]");

        // Zero limit
        let p5 = read_orc_data_from_slice(bytes, 0, 0).unwrap();
        assert_eq!(p5.row_count, 0);
        assert_eq!(p5.rows_json, "[]");
    }

    #[test]
    fn test_empty_orc_file() {
        let bytes = build_empty_orc();
        let meta = read_orc_metadata_from_slice(bytes.clone()).unwrap();
        assert_eq!(meta.num_rows, "0");
        assert_eq!(meta.num_columns, 2);
        assert_eq!(meta.stripe_count, 0);

        let page = read_orc_data_from_slice(bytes, 0, 100).unwrap();
        assert_eq!(page.row_count, 0);
        assert_eq!(page.rows_json, "[]");
    }

    #[test]
    fn test_invalid_orc_bytes() {
        assert!(read_orc_metadata_from_slice(Bytes::from_static(b"")).is_err());
        assert!(read_orc_metadata_from_slice(Bytes::from_static(b"ORC")).is_err());
        assert!(read_orc_metadata_from_slice(Bytes::from_static(b"NOT_AN_ORC_FILE")).is_err());
        assert!(read_orc_data_from_slice(Bytes::from_static(b"ORC\x00\x01\x02"), 0, 10).is_err());
    }

    #[test]
    fn test_arrow_value_to_json_rich_types() {
        // Large i64 / u64 outside JS safe integer range
        let i64_arr = Int64Array::from(vec![Some(i64::MAX), Some(i64::MIN), Some(42), None]);
        assert_eq!(
            arrow_value_to_json(&i64_arr, 0),
            Value::String(i64::MAX.to_string())
        );
        assert_eq!(
            arrow_value_to_json(&i64_arr, 1),
            Value::String(i64::MIN.to_string())
        );
        assert_eq!(
            arrow_value_to_json(&i64_arr, 2),
            Value::Number(Number::from(42))
        );
        assert_eq!(arrow_value_to_json(&i64_arr, 3), Value::Null);

        let u64_arr = UInt64Array::from(vec![Some(u64::MAX), Some(7)]);
        assert_eq!(
            arrow_value_to_json(&u64_arr, 0),
            Value::String(u64::MAX.to_string())
        );
        assert_eq!(
            arrow_value_to_json(&u64_arr, 1),
            Value::Number(Number::from(7))
        );

        // Primitives: Int8, Int16, Int32, Float32
        assert_eq!(
            arrow_value_to_json(&Int8Array::from(vec![-8]), 0),
            Value::from(-8)
        );
        assert_eq!(
            arrow_value_to_json(&Int16Array::from(vec![300]), 0),
            Value::from(300)
        );
        assert_eq!(
            arrow_value_to_json(&Int32Array::from(vec![100_000]), 0),
            Value::from(100_000)
        );
        assert_eq!(
            arrow_value_to_json(&Float32Array::from(vec![f32::NAN]), 0),
            Value::from("NaN")
        );
        assert_eq!(
            arrow_value_to_json(&Float32Array::from(vec![f32::INFINITY]), 0),
            Value::from("Infinity")
        );
        assert_eq!(
            arrow_value_to_json(&Float32Array::from(vec![f32::NEG_INFINITY]), 0),
            Value::from("-Infinity")
        );

        // Date32, Timestamp, Decimal128
        let date_arr = Date32Array::from(vec![Some(0)]);
        assert_eq!(arrow_value_to_json(&date_arr, 0), Value::from("1970-01-01"));

        let ts_arr = TimestampNanosecondArray::from(vec![Some(0)]);
        assert!(arrow_value_to_json(&ts_arr, 0)
            .as_str()
            .unwrap()
            .starts_with("1970-01-01"));

        let dec_arr = Decimal128Array::from(vec![Some(12345)])
            .with_precision_and_scale(10, 2)
            .unwrap();
        assert_eq!(arrow_value_to_json(&dec_arr, 0), Value::from("123.45"));

        // Struct
        let fields = Fields::from(vec![
            Field::new("k", ArrowDataType::Utf8, true),
            Field::new("v", ArrowDataType::Int32, true),
        ]);
        let struct_arr = StructArray::new(
            fields,
            vec![
                Arc::new(StringArray::from(vec![Some("a"), None])),
                Arc::new(Int32Array::from(vec![Some(1), Some(2)])),
            ],
            Some(NullBuffer::from(vec![true, false])),
        );
        assert_eq!(
            arrow_value_to_json(&struct_arr, 0),
            serde_json::json!({ "k": "a", "v": 1 })
        );
        assert_eq!(arrow_value_to_json(&struct_arr, 1), Value::Null);

        // List
        let values = Arc::new(Int32Array::from(vec![Some(10), None, Some(30)]));
        let offsets = OffsetBuffer::new(ScalarBuffer::from(vec![0i32, 2, 3]));
        let list_arr = ListArray::new(
            Arc::new(Field::new("item", ArrowDataType::Int32, true)),
            offsets,
            values,
            None,
        );
        assert_eq!(
            arrow_value_to_json(&list_arr, 0),
            serde_json::json!([10, null])
        );
        assert_eq!(arrow_value_to_json(&list_arr, 1), serde_json::json!([30]));

        // Map
        let mut map_builder = MapBuilder::new(None, StringBuilder::new(), Int32Array::builder(2));
        map_builder.keys().append_value("foo");
        map_builder.values().append_value(1);
        map_builder.keys().append_value("bar");
        map_builder.values().append_null();
        map_builder.append(true).unwrap();
        let map_arr = map_builder.finish();
        assert_eq!(
            arrow_value_to_json(&map_arr, 0),
            serde_json::json!({ "foo": 1, "bar": null })
        );

        // Sparse Union
        let union_fields = UnionFields::from_iter([
            (0i8, Arc::new(Field::new("i", ArrowDataType::Int32, true))),
            (1i8, Arc::new(Field::new("s", ArrowDataType::Utf8, true))),
        ]);
        let union_arr = UnionArray::try_new(
            union_fields,
            ScalarBuffer::from(vec![0i8, 1i8]),
            None,
            vec![
                Arc::new(Int32Array::from(vec![Some(99), None])),
                Arc::new(StringArray::from(vec![None, Some("hi")])),
            ],
        )
        .unwrap();
        assert_eq!(arrow_value_to_json(&union_arr, 0), Value::from(99));
        assert_eq!(arrow_value_to_json(&union_arr, 1), Value::from("hi"));
    }

    #[tokio::test]
    async fn test_async_chunk_reader_range_pruning_and_zero_length() {
        let bytes = build_multi_stripe_orc();
        let meta_builder = ArrowReaderBuilder::try_new(bytes.clone()).unwrap();
        let stripes = meta_builder.file_metadata().stripe_metadatas().to_vec();
        assert_eq!(stripes.len(), 3);
        let stripe2_start = stripes[2].offset();
        let stripe0_end = stripes[1].offset();
        let stripe1_end = stripes[2].offset();

        // Verify zero-length read short-circuits without calling StorageClient::read_file_range
        let client_zero = Arc::new(MockStorageClient::new(bytes.clone()));
        assert_eq!(
            ProtocolHandler::extract_relative_path("local:///tmp/sample.orc", client_zero.as_ref()),
            "/tmp/sample.orc"
        );
        assert_eq!(
            ProtocolHandler::extract_relative_path("test.orc", client_zero.as_ref()),
            "test.orc"
        );
        let mut reader_zero =
            StorageAsyncChunkReader::new(client_zero.clone(), "test.orc".to_string(), None);
        let empty = reader_zero.get_bytes(10, 0).await.unwrap();
        assert!(empty.is_empty());
        assert!(client_zero.range_calls.lock().unwrap().is_empty());

        // Verify compute_stripe_slice precisely prunes stripe 0 and stripe 1
        let (byte_range, local_offset) = compute_stripe_slice(&stripes, 9, 3).unwrap();
        let range = byte_range.expect("byte range should be present");
        assert_eq!(local_offset, 0);
        assert!(range.contains(&(stripe2_start as usize)));
        assert!(!range.contains(&(stripes[0].offset() as usize)));
        assert!(!range.contains(&(stripes[1].offset() as usize)));

        let (cross_range, cross_offset) = compute_stripe_slice(&stripes, 5, 5).unwrap();
        let cross_range = cross_range.expect("cross range should be present");
        assert_eq!(cross_offset, 1); // stripe 1 starts at row 4
        assert!(!cross_range.contains(&(stripes[0].offset() as usize)));
        assert!(cross_range.contains(&(stripes[1].offset() as usize)));
        assert!(cross_range.contains(&(stripe2_start as usize)));

        // Verify reading stripe 2 only (rows 9..12) skips stripe 0 and stripe 1 after tail read
        let client = Arc::new(MockStorageClient::new(bytes.clone()));
        let page = read_orc_data_with_client(client.clone(), "test.orc".to_string(), 9, 3)
            .await
            .unwrap();
        let rows = parse_rows(&page);
        let ids: Vec<i64> = rows.iter().map(|v| v["id"].as_i64().unwrap()).collect();
        assert_eq!(ids, vec![9, 10, 11]);

        let calls = client.range_calls.lock().unwrap().clone();
        assert!(calls.len() >= 2);
        // Skip the initial metadata tail read (which covers the whole file for tiny files < DEFAULT_FOOTER_SIZE)
        for (start, len) in calls.iter().skip(1).copied() {
            let end = start + len;
            let overlaps_stripe0 = start < stripe0_end && end > stripes[0].offset();
            let overlaps_stripe1 = start < stripe1_end && end > stripes[1].offset();
            assert!(
                !overlaps_stripe0 && !overlaps_stripe1,
                "Unexpected stripe read overlapping skipped stripe 0/1: {}..{} (stripe2 starts at {})",
                start,
                end,
                stripe2_start
            );
        }

        // Verify metadata read only requests tail bytes (single read)
        let meta_client = Arc::new(MockStorageClient::new(bytes.clone()));
        let meta_reader = StorageAsyncChunkReader::new(
            meta_client.clone(),
            "test.orc".to_string(),
            Some(bytes.len() as u64),
        );
        let parsed = ArrowReaderBuilder::try_new_async(meta_reader)
            .await
            .unwrap();
        assert_eq!(parsed.file_metadata().number_of_rows(), 12);
        let meta_calls = meta_client.range_calls.lock().unwrap().clone();
        assert_eq!(meta_calls.len(), 1);
    }

    fn build_single_stripe_timestamp_orc() -> Bytes {
        use orc_rust::proto::{
            column_encoding, r#type, stream, ColumnEncoding, Footer, Stream, StripeInformation,
            Type,
        };

        // orc-rust 0.8.0 ArrowWriter 暂不支持写入 Timestamp，手工构造极简 1-stripe RLE v1 ORC 文件
        // (struct<id:bigint, ts:timestamp>, 3 行无空值)
        let id_data = [0xFDu8, 0x02, 0x04, 0x06]; // literals(3), zigzag: 1, 2, 3
        let ts_data = [0xFDu8, 0x00, 0x78, 0x02]; // literals(3), zigzag seconds from 2015-01-01: 0, 60, 1
        let ts_secondary = [0xFDu8, 0x00, 0x00, 0x00]; // literals(3), nanos: 0, 0, 0

        let mut buf = Vec::new();
        buf.extend_from_slice(b"ORC");
        let stripe_offset = buf.len() as u64;
        buf.extend_from_slice(&id_data);
        buf.extend_from_slice(&ts_data);
        buf.extend_from_slice(&ts_secondary);
        let data_length = (id_data.len() + ts_data.len() + ts_secondary.len()) as u64;

        let stripe_footer = StripeFooter {
            streams: vec![
                Stream {
                    kind: Some(stream::Kind::Data.into()),
                    column: Some(1),
                    length: Some(id_data.len() as u64),
                },
                Stream {
                    kind: Some(stream::Kind::Data.into()),
                    column: Some(2),
                    length: Some(ts_data.len() as u64),
                },
                Stream {
                    kind: Some(stream::Kind::Secondary.into()),
                    column: Some(2),
                    length: Some(ts_secondary.len() as u64),
                },
            ],
            columns: vec![
                ColumnEncoding {
                    kind: Some(column_encoding::Kind::Direct.into()),
                    ..Default::default()
                },
                ColumnEncoding {
                    kind: Some(column_encoding::Kind::Direct.into()),
                    ..Default::default()
                },
                ColumnEncoding {
                    kind: Some(column_encoding::Kind::Direct.into()),
                    ..Default::default()
                },
            ],
            writer_timezone: None,
            encryption: vec![],
        };
        let sf_bytes = stripe_footer.encode_to_vec();
        buf.extend_from_slice(&sf_bytes);

        let footer = Footer {
            header_length: Some(3),
            content_length: Some(3 + data_length + sf_bytes.len() as u64),
            stripes: vec![StripeInformation {
                offset: Some(stripe_offset),
                index_length: Some(0),
                data_length: Some(data_length),
                footer_length: Some(sf_bytes.len() as u64),
                number_of_rows: Some(3),
                ..Default::default()
            }],
            types: vec![
                Type {
                    kind: Some(r#type::Kind::Struct.into()),
                    subtypes: vec![1, 2],
                    field_names: vec!["id".to_string(), "ts".to_string()],
                    ..Default::default()
                },
                Type {
                    kind: Some(r#type::Kind::Long.into()),
                    ..Default::default()
                },
                Type {
                    kind: Some(r#type::Kind::Timestamp.into()),
                    ..Default::default()
                },
            ],
            number_of_rows: Some(3),
            ..Default::default()
        };
        let footer_bytes = footer.encode_to_vec();
        buf.extend_from_slice(&footer_bytes);

        let postscript = PostScript {
            footer_length: Some(footer_bytes.len() as u64),
            compression: Some(CompressionKind::None.into()),
            compression_block_size: None,
            version: vec![0, 12],
            metadata_length: Some(0),
            writer_version: Some(u32::MAX),
            stripe_statistics_length: None,
            magic: Some("ORC".to_string()),
        };
        let ps_bytes = postscript.encode_to_vec();
        buf.extend_from_slice(&ps_bytes);
        buf.push(ps_bytes.len() as u8);

        Bytes::from(buf)
    }

    fn wrap_orc_original(raw: &[u8]) -> Vec<u8> {
        let mut out =
            Vec::with_capacity(raw.len() + raw.len().div_ceil(MAX_UNCOMPRESSED_ORC_BLOCK) * 3);
        for chunk in raw.chunks(MAX_UNCOMPRESSED_ORC_BLOCK) {
            let header = ((chunk.len() as u32) << 1) | 1;
            let hdr = header.to_le_bytes();
            out.extend_from_slice(&hdr[..3]);
            out.extend_from_slice(chunk);
        }
        out
    }

    fn wrap_orc_zlib(raw: &[u8]) -> Vec<u8> {
        use flate2::write::DeflateEncoder;
        use std::io::Write;

        let mut encoder = DeflateEncoder::new(Vec::new(), flate2::Compression::default());
        encoder.write_all(raw).expect("deflate write");
        let compressed = encoder.finish().expect("deflate finish");
        let header = (compressed.len() as u32) << 1; // flag bit 0 = Compressed
        let hdr = header.to_le_bytes();
        let mut out = Vec::with_capacity(3 + compressed.len());
        out.extend_from_slice(&hdr[..3]);
        out.extend_from_slice(&compressed);
        out
    }

    fn rewrite_orc_stripe_writer_timezone(
        orc_bytes: &[u8],
        tz: Option<&str>,
        zlib_compress_footer: bool,
    ) -> Bytes {
        let ps_len = *orc_bytes.last().expect("non-empty orc") as usize;
        let ps_end = orc_bytes.len() - 1;
        let ps_start = ps_end - ps_len;
        let mut postscript =
            PostScript::decode(&orc_bytes[ps_start..ps_end]).expect("decode postscript");
        assert_eq!(postscript.compression(), CompressionKind::None);

        let footer_len = postscript.footer_length.expect("footer length") as usize;
        let metadata_len = postscript.metadata_length.expect("metadata length") as usize;
        let footer_start = ps_start - footer_len;
        let metadata_start = footer_start - metadata_len;
        let metadata_bytes = &orc_bytes[metadata_start..footer_start];

        let mut footer =
            orc_rust::proto::Footer::decode(&orc_bytes[footer_start..ps_start]).expect("footer");

        let mut out = Vec::new();
        out.extend_from_slice(b"ORC");

        for stripe in &mut footer.stripes {
            let old_offset = stripe.offset() as usize;
            let old_index_len = stripe.index_length() as usize;
            let old_data_len = stripe.data_length() as usize;
            let old_footer_len = stripe.footer_length() as usize;
            let old_footer_start = old_offset + old_index_len + old_data_len;
            let mut stripe_footer = StripeFooter::decode(
                &orc_bytes[old_footer_start..old_footer_start + old_footer_len],
            )
            .expect("decode stripe footer");
            stripe_footer.writer_timezone = tz.map(str::to_string);

            let new_offset = out.len() as u64;
            if zlib_compress_footer {
                assert_eq!(old_index_len, 0, "expected no row index in test stripe");
                let mut cur_in = old_offset;
                let mut new_data_len = 0u64;
                for stream in &mut stripe_footer.streams {
                    let s_len = stream.length() as usize;
                    let wrapped = wrap_orc_original(&orc_bytes[cur_in..cur_in + s_len]);
                    cur_in += s_len;
                    stream.length = Some(wrapped.len() as u64);
                    new_data_len += wrapped.len() as u64;
                    out.extend_from_slice(&wrapped);
                }
                let encoded_sf = stripe_footer.encode_to_vec();
                let compressed_sf = wrap_orc_zlib(&encoded_sf);
                out.extend_from_slice(&compressed_sf);
                stripe.offset = Some(new_offset);
                stripe.index_length = Some(0);
                stripe.data_length = Some(new_data_len);
                stripe.footer_length = Some(compressed_sf.len() as u64);
            } else {
                out.extend_from_slice(&orc_bytes[old_offset..old_footer_start]);
                let encoded_sf = stripe_footer.encode_to_vec();
                out.extend_from_slice(&encoded_sf);
                stripe.offset = Some(new_offset);
                stripe.index_length = Some(old_index_len as u64);
                stripe.data_length = Some(old_data_len as u64);
                stripe.footer_length = Some(encoded_sf.len() as u64);
            }
        }

        let new_metadata_bytes = if zlib_compress_footer && !metadata_bytes.is_empty() {
            wrap_orc_original(metadata_bytes)
        } else {
            metadata_bytes.to_vec()
        };
        out.extend_from_slice(&new_metadata_bytes);

        let encoded_footer = footer.encode_to_vec();
        let new_footer_bytes = if zlib_compress_footer {
            wrap_orc_original(&encoded_footer)
        } else {
            encoded_footer
        };
        out.extend_from_slice(&new_footer_bytes);

        postscript.metadata_length = Some(new_metadata_bytes.len() as u64);
        postscript.footer_length = Some(new_footer_bytes.len() as u64);
        if zlib_compress_footer {
            postscript.compression = Some(CompressionKind::Zlib.into());
            postscript.compression_block_size = Some(MAX_UNCOMPRESSED_ORC_BLOCK as u64);
        }
        let encoded_ps = postscript.encode_to_vec();
        out.extend_from_slice(&encoded_ps);
        out.push(encoded_ps.len() as u8);

        Bytes::from(out)
    }

    #[test]
    fn test_normalize_writer_timezone_mappings() {
        use chrono::TimeZone;

        assert_eq!(normalize_writer_timezone(""), None);
        assert_eq!(normalize_writer_timezone("   "), None);

        assert_eq!(normalize_writer_timezone("UTC").as_deref(), Some("UTC"));
        assert_eq!(
            normalize_writer_timezone("Asia/Shanghai").as_deref(),
            Some("Asia/Shanghai")
        );
        assert_eq!(
            normalize_writer_timezone("Etc/GMT-8").as_deref(),
            Some("Etc/GMT-8")
        );
        assert_eq!(
            normalize_writer_timezone("asia/shanghai").as_deref(),
            Some("Asia/Shanghai")
        );
        assert_eq!(normalize_writer_timezone("utc").as_deref(), Some("UTC"));

        // Fixed offsets -> POSIX Etc/GMT (sign inverted)
        for input in ["GMT+08:00", "GMT+8", "UTC+08:00", "+08:00", "+0800"] {
            assert_eq!(
                normalize_writer_timezone(input).as_deref(),
                Some("Etc/GMT-8"),
                "failed for {}",
                input
            );
        }
        let etc_plus8: Tz = "Etc/GMT-8".parse().unwrap();
        let shanghai: Tz = "Asia/Shanghai".parse().unwrap();
        assert_eq!(
            etc_plus8
                .with_ymd_and_hms(2015, 1, 1, 0, 0, 0)
                .unwrap()
                .timestamp(),
            shanghai
                .with_ymd_and_hms(2015, 1, 1, 0, 0, 0)
                .unwrap()
                .timestamp()
        );

        for input in ["GMT-05:00", "UTC-5", "-05:00"] {
            assert_eq!(
                normalize_writer_timezone(input).as_deref(),
                Some("Etc/GMT+5"),
                "failed for {}",
                input
            );
        }
        let etc_minus5: Tz = "Etc/GMT+5".parse().unwrap();
        assert_eq!(
            etc_minus5
                .with_ymd_and_hms(2015, 1, 1, 0, 0, 0)
                .unwrap()
                .timestamp(),
            1_420_070_400 + 5 * 3600
        );

        for input in ["GMT+00:00", "UTC+0", "Z", "+00:00"] {
            assert_eq!(
                normalize_writer_timezone(input).as_deref(),
                Some("UTC"),
                "failed for {}",
                input
            );
        }

        assert_eq!(
            normalize_writer_timezone("Asia/Beijing").as_deref(),
            Some("Asia/Shanghai")
        );
        assert_eq!(
            normalize_writer_timezone("CTT").as_deref(),
            Some("Asia/Shanghai")
        );
        assert_eq!(
            normalize_writer_timezone("China Standard Time").as_deref(),
            Some("Asia/Shanghai")
        );
        assert_eq!(
            normalize_writer_timezone("JST").as_deref(),
            Some("Asia/Tokyo")
        );
        assert_eq!(
            normalize_writer_timezone("PST").as_deref(),
            Some("America/Los_Angeles")
        );
        assert_eq!(
            normalize_writer_timezone("GMT Standard Time").as_deref(),
            Some("Europe/London")
        );

        assert_eq!(normalize_writer_timezone("GMT+05:30"), None);
        assert_eq!(normalize_writer_timezone("Custom/Invalid"), None);
    }

    #[tokio::test]
    async fn test_orc_with_non_iana_writer_timezone_uncompressed_and_zlib() {
        let base = build_single_stripe_timestamp_orc();

        let shanghai_orc = rewrite_orc_stripe_writer_timezone(&base, Some("Asia/Shanghai"), false);
        let shanghai_rows = parse_rows(&read_orc_data_from_slice(shanghai_orc, 0, 10).unwrap());

        for (tz, zlib) in [
            ("", false),
            ("", true),
            ("GMT+08:00", false),
            ("GMT+08:00", true),
            ("Asia/Beijing", false),
            ("Asia/Beijing", true),
            ("Custom/UnknownTZ", false),
            ("Custom/UnknownTZ", true),
        ] {
            let crafted = rewrite_orc_stripe_writer_timezone(&base, Some(tz), zlib);

            let sync_page = read_orc_data_from_slice(crafted.clone(), 0, 10)
                .unwrap_or_else(|e| panic!("sync failed for tz={:?}, zlib={}: {}", tz, zlib, e));
            let sync_rows = parse_rows(&sync_page);
            assert_eq!(sync_rows.len(), 3);

            let client = Arc::new(MockStorageClient::new(crafted));
            let async_page = read_orc_data_with_client(client, "tz.orc".to_string(), 0, 10)
                .await
                .unwrap_or_else(|e| panic!("async failed for tz={:?}, zlib={}: {}", tz, zlib, e));
            let async_rows = parse_rows(&async_page);
            assert_eq!(async_rows, sync_rows);

            if tz == "GMT+08:00" {
                assert_eq!(sync_rows, shanghai_rows);
            }
        }
    }

    #[tokio::test]
    async fn test_invalid_and_corrupt_non_orc_files_return_err_without_panic() {
        let mut bogus_len_orc = b"ORC".to_vec();
        let huge_ps = PostScript {
            footer_length: Some(u64::MAX / 2),
            metadata_length: Some(u64::MAX / 2),
            compression: Some(CompressionKind::None.into()),
            version: vec![0, 12],
            magic: Some("ORC".to_string()),
            ..Default::default()
        };
        let huge_ps_bytes = huge_ps.encode_to_vec();
        bogus_len_orc.extend_from_slice(&huge_ps_bytes);
        bogus_len_orc.push(huge_ps_bytes.len() as u8);

        let mut corrupt_zlib_orc = b"ORC".to_vec();
        corrupt_zlib_orc.extend_from_slice(&[0x01, 0x02]); // truncated compressed footer header
        let zlib_ps = PostScript {
            footer_length: Some(2),
            metadata_length: Some(0),
            compression: Some(CompressionKind::Zlib.into()),
            version: vec![0, 12],
            magic: Some("ORC".to_string()),
            ..Default::default()
        };
        let zlib_ps_bytes = zlib_ps.encode_to_vec();
        corrupt_zlib_orc.extend_from_slice(&zlib_ps_bytes);
        corrupt_zlib_orc.push(zlib_ps_bytes.len() as u8);

        let cases: Vec<(&str, Bytes)> = vec![
            ("json", Bytes::from_static(br#"{"hello":"world"}"#)),
            ("fake_parquet", Bytes::from_static(b"PAR1xxxxPAR1")),
            ("huge_footer_len", Bytes::from(bogus_len_orc)),
            ("corrupt_zlib_footer", Bytes::from(corrupt_zlib_orc)),
        ];

        for (label, payload) in cases {
            assert!(
                read_orc_metadata_from_slice(payload.clone()).is_err(),
                "slice metadata unexpectedly succeeded for {}",
                label
            );
            assert!(
                read_orc_data_from_slice(payload.clone(), 0, 10).is_err(),
                "slice data unexpectedly succeeded for {}",
                label
            );

            let client = Arc::new(MockStorageClient::new(payload));
            assert!(
                read_orc_metadata_with_client(client.clone(), "bad.orc".to_string())
                    .await
                    .is_err(),
                "async metadata unexpectedly succeeded for {}",
                label
            );
            assert!(
                read_orc_data_with_client(client, "bad.orc".to_string(), 0, 10)
                    .await
                    .is_err(),
                "async data unexpectedly succeeded for {}",
                label
            );
        }
    }

    #[tokio::test]
    async fn test_panic_isolation_helpers() {
        let async_err = run_orc_async_isolated::<(), _>(async {
            panic!("simulated orc panic");
        })
        .await
        .expect_err("async panic should become Err");
        assert!(async_err.contains("simulated orc panic"), "{}", async_err);

        let blocking_err = run_orc_blocking_isolated::<(), _>(|| {
            panic!("simulated orc panic");
        })
        .await
        .expect_err("blocking panic should become Err");
        assert!(
            blocking_err.contains("simulated orc panic"),
            "{}",
            blocking_err
        );
    }
}
