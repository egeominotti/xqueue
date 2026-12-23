//! Zero-`serde_json::Value` streaming JSON -> JS-safe MessagePack encoder
//! used by the synchronous `POST /queues/:queue/jobs` HTTP fast path.

use serde::de::{self, Deserialize, DeserializeSeed, Deserializer, MapAccess, SeqAccess, Visitor};
use smallvec::SmallVec;
use std::borrow::Cow;
use std::fmt;
use xqueue_core::codec::write_js_safe_i64;

/// True zero-copy borrowed JSON string (unlike `serde`'s default `Cow<'de, str>` impl,
/// which always allocates a `String` even for unescaped JSON keys/values).
pub(super) struct ZeroCopyStr<'de>(pub(super) Cow<'de, str>);

impl<'de> Deserialize<'de> for ZeroCopyStr<'de> {
    #[inline]
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct V;
        impl<'de> Visitor<'de> for V {
            type Value = ZeroCopyStr<'de>;
            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a string")
            }
            #[inline]
            fn visit_borrowed_str<E: de::Error>(self, v: &'de str) -> Result<Self::Value, E> {
                Ok(ZeroCopyStr(Cow::Borrowed(v)))
            }
            #[inline]
            fn visit_str<E: de::Error>(self, v: &str) -> Result<Self::Value, E> {
                Ok(ZeroCopyStr(Cow::Owned(v.to_owned())))
            }
            #[inline]
            fn visit_string<E: de::Error>(self, v: String) -> Result<Self::Value, E> {
                Ok(ZeroCopyStr(Cow::Owned(v)))
            }
        }
        deserializer.deserialize_str(V)
    }
}

pub(super) const MAX_FAST_DATA_BYTES: usize = 4 * 1024 * 1024;

pub(super) struct DataBuf(pub(super) SmallVec<[u8; 64]>);

impl DataBuf {
    #[inline]
    pub(super) fn new() -> Self {
        Self(SmallVec::new())
    }
    #[inline]
    pub(super) fn clear(&mut self) {
        self.0.clear();
    }
    #[inline]
    pub(super) fn len(&self) -> usize {
        self.0.len()
    }
    #[inline]
    pub(super) fn as_slice(&self) -> &[u8] {
        self.0.as_slice()
    }
}

impl std::io::Write for DataBuf {
    #[inline]
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.extend_from_slice(buf);
        Ok(buf.len())
    }
    #[inline]
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

#[inline]
fn patch_container_header(
    buf: &mut SmallVec<[u8; 64]>,
    pos: usize,
    count: u32,
    fix_base: u8,
    tag16: u8,
    tag32: u8,
) {
    if count <= 15 {
        buf[pos] = fix_base | (count as u8);
    } else if count <= u16::MAX as u32 {
        let old_len = buf.len();
        buf.resize(old_len + 2, 0);
        buf.copy_within(pos + 1..old_len, pos + 3);
        buf[pos] = tag16;
        buf[pos + 1..pos + 3].copy_from_slice(&(count as u16).to_be_bytes());
    } else {
        let old_len = buf.len();
        buf.resize(old_len + 4, 0);
        buf.copy_within(pos + 1..old_len, pos + 5);
        buf[pos] = tag32;
        buf[pos + 1..pos + 5].copy_from_slice(&count.to_be_bytes());
    }
}

pub(super) struct MsgpackJsonSeed<'a>(pub(super) &'a mut DataBuf);

impl<'de> DeserializeSeed<'de> for MsgpackJsonSeed<'_> {
    type Value = ();
    fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<(), D::Error> {
        deserializer.deserialize_any(self)
    }
}

impl<'de> Visitor<'de> for MsgpackJsonSeed<'_> {
    type Value = ();
    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("JSON value")
    }
    fn visit_unit<E: de::Error>(self) -> Result<(), E> {
        let _ = rmp::encode::write_nil(self.0);
        Ok(())
    }
    fn visit_bool<E: de::Error>(self, v: bool) -> Result<(), E> {
        let _ = rmp::encode::write_bool(self.0, v);
        Ok(())
    }
    fn visit_i64<E: de::Error>(self, v: i64) -> Result<(), E> {
        let _ = write_js_safe_i64(self.0, v);
        Ok(())
    }
    fn visit_u64<E: de::Error>(self, v: u64) -> Result<(), E> {
        if v <= i32::MAX as u64 {
            let _ = write_js_safe_i64(self.0, v as i64);
        } else {
            let _ = rmp::encode::write_f64(self.0, v as f64);
        }
        Ok(())
    }
    fn visit_f64<E: de::Error>(self, v: f64) -> Result<(), E> {
        let _ = rmp::encode::write_f64(self.0, v);
        Ok(())
    }
    fn visit_str<E: de::Error>(self, v: &str) -> Result<(), E> {
        let _ = rmp::encode::write_str(self.0, v);
        Ok(())
    }
    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<(), A::Error> {
        let pos = self.0.len();
        self.0.0.push(0);
        let mut count = 0u32;
        while seq.next_element_seed(MsgpackJsonSeed(self.0))?.is_some() {
            count = count.saturating_add(1);
            if self.0.len() > MAX_FAST_DATA_BYTES {
                return Err(de::Error::custom("fallback"));
            }
        }
        patch_container_header(&mut self.0.0, pos, count, 0x90, 0xdc, 0xdd);
        Ok(())
    }
    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<(), A::Error> {
        let pos = self.0.len();
        self.0.0.push(0);
        let mut count = 0u32;
        while let Some(k) = map.next_key::<ZeroCopyStr<'de>>()? {
            let _ = rmp::encode::write_str(self.0, &k.0);
            map.next_value_seed(MsgpackJsonSeed(self.0))?;
            count = count.saturating_add(1);
            if self.0.len() > MAX_FAST_DATA_BYTES {
                return Err(de::Error::custom("fallback"));
            }
        }
        patch_container_header(&mut self.0.0, pos, count, 0x80, 0xde, 0xdf);
        Ok(())
    }
}

pub(super) struct NullOnlySeed;

impl<'de> DeserializeSeed<'de> for NullOnlySeed {
    type Value = ();
    fn deserialize<D: Deserializer<'de>>(self, de: D) -> Result<(), D::Error> {
        struct V;
        impl Visitor<'_> for V {
            type Value = ();
            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("null")
            }
            fn visit_unit<E: de::Error>(self) -> Result<(), E> {
                Ok(())
            }
        }
        de.deserialize_unit(V)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use xqueue_core::codec::json_to_msgpack_bytes;

    #[test]
    fn streaming_msgpack_matches_json_to_msgpack_bytes() {
        let samples = [
            serde_json::json!({"i": 42, "ok": true, "s": "hi", "n": null}),
            serde_json::json!({"arr": (0..20).collect::<Vec<_>>(), "ts": 1700000000000i64, "neg": -500}),
            serde_json::json!({"a0":0,"a1":1,"a2":2,"a3":3,"a4":4,"a5":5,"a6":6,"a7":7,"a8":8,"a9":9,"a10":10,"a11":11,"a12":12,"a13":13,"a14":14,"a15":15,"a16":16}),
        ];
        for s in samples {
            let raw = serde_json::to_vec(&s).unwrap();
            let mut buf = DataBuf::new();
            let mut de = serde_json::Deserializer::from_slice(&raw);
            MsgpackJsonSeed(&mut buf).deserialize(&mut de).unwrap();
            de.end().unwrap();
            let expected = json_to_msgpack_bytes(&s).unwrap();
            assert_eq!(buf.as_slice(), expected.as_ref());
        }
    }
}
