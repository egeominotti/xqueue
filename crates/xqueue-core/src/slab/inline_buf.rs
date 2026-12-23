//! 100% safe, zero-`unsafe` 24-byte inline-or-heap byte/string buffers (`CompactBytes`, `CompactStr`).
//! Payloads and job names up to 22 bytes live completely inline with zero `malloc`/`free` calls,
//! cutting 1M-job RAM and eliminating per-job heap allocations on `PUSH`/`PUSHB`/`PULLB`/`ACKB`.

use serde::{Deserialize, Deserializer, Serialize, Serializer};
use std::fmt;
use std::hash::{Hash, Hasher};
use std::ops::Deref;

pub const INLINE_CAP: usize = 22;

/// 24-byte byte slice storing up to 22 bytes inline with zero heap allocation.
#[derive(Clone, Eq)]
pub enum CompactBytes {
    Inline { len: u8, buf: [u8; INLINE_CAP] },
    Heap(Box<[u8]>),
}

const _: () = assert!(std::mem::size_of::<CompactBytes>() == 24);

impl CompactBytes {
    /// MsgPack `nil` (`0xc0`) stored inline with zero heap allocation.
    #[inline]
    pub const fn nil() -> Self {
        let mut buf = [0u8; INLINE_CAP];
        buf[0] = 0xc0;
        Self::Inline { len: 1, buf }
    }

    #[inline]
    pub fn from_slice(data: &[u8]) -> Self {
        if data.len() <= INLINE_CAP {
            let mut buf = [0u8; INLINE_CAP];
            buf[..data.len()].copy_from_slice(data);
            Self::Inline {
                len: data.len() as u8,
                buf,
            }
        } else {
            Self::Heap(data.to_vec().into_boxed_slice())
        }
    }

    #[inline]
    pub fn from_boxed(data: Box<[u8]>) -> Self {
        if data.len() <= INLINE_CAP {
            Self::from_slice(&data)
        } else {
            Self::Heap(data)
        }
    }

    #[inline]
    pub fn as_slice(&self) -> &[u8] {
        match self {
            Self::Inline { len, buf } => &buf[..*len as usize],
            Self::Heap(b) => b,
        }
    }

    #[inline]
    pub fn to_boxed_slice(&self) -> Box<[u8]> {
        match self {
            Self::Inline { len, buf } => buf[..*len as usize].to_vec().into_boxed_slice(),
            Self::Heap(b) => b.clone(),
        }
    }

    #[inline]
    pub fn into_boxed_slice(self) -> Box<[u8]> {
        match self {
            Self::Inline { len, buf } => buf[..len as usize].to_vec().into_boxed_slice(),
            Self::Heap(b) => b,
        }
    }
}

impl Default for CompactBytes {
    #[inline]
    fn default() -> Self {
        Self::nil()
    }
}

impl Deref for CompactBytes {
    type Target = [u8];
    #[inline]
    fn deref(&self) -> &[u8] {
        self.as_slice()
    }
}

impl AsRef<[u8]> for CompactBytes {
    #[inline]
    fn as_ref(&self) -> &[u8] {
        self.as_slice()
    }
}

impl PartialEq for CompactBytes {
    #[inline]
    fn eq(&self, other: &Self) -> bool {
        self.as_slice() == other.as_slice()
    }
}

impl fmt::Debug for CompactBytes {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("CompactBytes")
            .field(&self.as_slice())
            .finish()
    }
}

impl From<Box<[u8]>> for CompactBytes {
    #[inline]
    fn from(b: Box<[u8]>) -> Self {
        Self::from_boxed(b)
    }
}

impl From<Vec<u8>> for CompactBytes {
    #[inline]
    fn from(v: Vec<u8>) -> Self {
        if v.len() <= INLINE_CAP {
            Self::from_slice(&v)
        } else {
            Self::Heap(v.into_boxed_slice())
        }
    }
}

/// 24-byte UTF-8 string storing up to 22 bytes inline with zero heap allocation.
#[derive(Clone, Eq)]
pub enum CompactStr {
    Inline { len: u8, buf: [u8; INLINE_CAP] },
    Heap(Box<str>),
}

const _: () = assert!(std::mem::size_of::<CompactStr>() == 24);

impl CompactStr {
    #[inline]
    pub fn from_str_slice(s: &str) -> Self {
        let bytes = s.as_bytes();
        if bytes.len() <= INLINE_CAP {
            let mut buf = [0u8; INLINE_CAP];
            buf[..bytes.len()].copy_from_slice(bytes);
            Self::Inline {
                len: bytes.len() as u8,
                buf,
            }
        } else {
            Self::Heap(s.into())
        }
    }

    #[inline]
    pub fn as_str(&self) -> &str {
        match self {
            Self::Inline { len, buf } => {
                std::str::from_utf8(&buf[..*len as usize]).unwrap_or("")
            }
            Self::Heap(s) => s,
        }
    }

    #[inline]
    pub fn into_string(self) -> String {
        match self {
            Self::Inline { len, buf } => {
                std::str::from_utf8(&buf[..len as usize])
                    .unwrap_or("")
                    .to_string()
            }
            Self::Heap(s) => s.into_string(),
        }
    }
}

impl Deref for CompactStr {
    type Target = str;
    #[inline]
    fn deref(&self) -> &str {
        self.as_str()
    }
}

impl AsRef<str> for CompactStr {
    #[inline]
    fn as_ref(&self) -> &str {
        self.as_str()
    }
}

impl std::borrow::Borrow<str> for CompactStr {
    #[inline]
    fn borrow(&self) -> &str {
        self.as_str()
    }
}

impl PartialEq for CompactStr {
    #[inline]
    fn eq(&self, other: &Self) -> bool {
        self.as_str() == other.as_str()
    }
}

impl PartialEq<str> for CompactStr {
    #[inline]
    fn eq(&self, other: &str) -> bool {
        self.as_str() == other
    }
}

impl PartialEq<&str> for CompactStr {
    #[inline]
    fn eq(&self, other: &&str) -> bool {
        self.as_str() == *other
    }
}

impl PartialEq<String> for CompactStr {
    #[inline]
    fn eq(&self, other: &String) -> bool {
        self.as_str() == other.as_str()
    }
}

impl Hash for CompactStr {
    #[inline]
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.as_str().hash(state);
    }
}

impl Serialize for CompactStr {
    #[inline]
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        s.serialize_str(self.as_str())
    }
}

impl<'de> Deserialize<'de> for CompactStr {
    #[inline]
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        let s: std::borrow::Cow<'de, str> = Deserialize::deserialize(d)?;
        Ok(Self::from_str_slice(&s))
    }
}

impl fmt::Debug for CompactStr {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(self.as_str(), f)
    }
}

impl From<&str> for CompactStr {
    #[inline]
    fn from(s: &str) -> Self {
        Self::from_str_slice(s)
    }
}

impl From<String> for CompactStr {
    #[inline]
    fn from(s: String) -> Self {
        if s.len() <= INLINE_CAP {
            Self::from_str_slice(&s)
        } else {
            Self::Heap(s.into_boxed_str())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{CompactBytes, CompactStr, INLINE_CAP};

    #[test]
    fn compact_bytes_and_str_roundtrip_inline_and_heap() {
        for len in [0, 1, 7, 15, INLINE_CAP, INLINE_CAP + 1, 128, 4096] {
            let raw: Vec<u8> = (0..len).map(|i| (i % 251) as u8).collect();
            let cb = CompactBytes::from_slice(&raw);
            assert_eq!(cb.as_slice(), raw.as_slice());
            assert_eq!(cb.to_boxed_slice().as_ref(), raw.as_slice());
            assert_eq!(cb.clone().into_boxed_slice().as_ref(), raw.as_slice());

            let s: String = "a".repeat(len);
            let cs = CompactStr::from_str_slice(&s);
            assert_eq!(cs.as_str(), s.as_str());
            assert_eq!(cs.clone().into_string(), s);
        }
    }
}
