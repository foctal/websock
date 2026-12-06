//! QUIC variable-length integers for mux frame fields.
//!
//! Adapted from [quion's varint codec](https://github.com/foctal/quion/blob/ae16b6255e0993dde8f14d470ccce77b6572b4cc/quion-proto/src/varint.rs).

use core::fmt;

use bytes::{Buf, BufMut};
#[cfg(not(target_arch = "wasm32"))]
use tokio::io::{self, AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

/// An unsigned 62-bit integer with a 1-, 2-, 4-, or 8-byte wire representation.
#[derive(Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct VarInt(pub(crate) u64);

impl VarInt {
    /// Largest value accepted by the wire format.
    pub const MAX: Self = Self((1 << 62) - 1);
    /// Maximum width of an encoded integer, in bytes.
    pub const MAX_SIZE: usize = 8;

    /// Widen a 32-bit unsigned value.
    pub const fn from_u32(value: u32) -> Self {
        Self(value as u64)
    }

    /// Check that the value fits in 62 bits.
    pub fn from_u64(value: u64) -> Result<Self, VarIntBoundsExceeded> {
        if value <= Self::MAX.0 {
            Ok(Self(value))
        } else {
            Err(VarIntBoundsExceeded)
        }
    }

    /// Wrap a value whose range the caller has already checked.
    ///
    /// # Safety
    ///
    /// `value` must be at most [`Self::MAX`].
    pub const unsafe fn from_u64_unchecked(value: u64) -> Self {
        Self(value)
    }

    /// Return the numeric value without its wire length prefix.
    pub const fn into_inner(self) -> u64 {
        self.0
    }

    /// Return the width of the shortest encoding.
    pub fn size(self) -> usize {
        match self.0 {
            0..=63 => 1,
            64..=16_383 => 2,
            16_384..=1_073_741_823 => 4,
            _ => 8,
        }
    }

    /// Append the shortest encoding to a buffer.
    pub fn encode<B: BufMut>(&self, output: &mut B) {
        match self.size() {
            1 => output.put_u8(self.0 as u8),
            2 => output.put_u16(self.0 as u16 | 0x4000),
            4 => output.put_u32(self.0 as u32 | 0x8000_0000),
            _ => output.put_u64(self.0 | 0xc000_0000_0000_0000),
        }
    }

    /// Consume one encoded integer, accepting longer encodings of smaller values.
    /// If the input is truncated, only the leading byte is consumed, if present.
    pub fn decode<B: Buf>(input: &mut B) -> Result<Self, VarIntUnexpectedEnd> {
        let first = *input.chunk().first().ok_or(VarIntUnexpectedEnd)?;
        let width = wire_width(first);
        if input.remaining() < width {
            input.advance(1);
            return Err(VarIntUnexpectedEnd);
        }
        Ok(Self::decode_complete(input, width))
    }

    fn decode_complete(input: &mut impl Buf, width: usize) -> Self {
        Self(match width {
            1 => u64::from(input.get_u8() & 0x3f),
            2 => u64::from(input.get_u16() & 0x3fff),
            4 => u64::from(input.get_u32() & 0x3fff_ffff),
            _ => input.get_u64() & Self::MAX.0,
        })
    }

    /// Read one integer from a Tokio stream.
    #[cfg(not(target_arch = "wasm32"))]
    pub async fn read<S: AsyncRead + Unpin>(stream: &mut S) -> io::Result<Self> {
        let mut bytes = [0; Self::MAX_SIZE];
        bytes[0] = stream.read_u8().await?;
        let width = wire_width(bytes[0]);
        stream.read_exact(&mut bytes[1..width]).await?;
        Ok(Self::decode_complete(&mut &bytes[..width], width))
    }

    /// Write the shortest encoding to a Tokio stream.
    #[cfg(not(target_arch = "wasm32"))]
    pub async fn write<S: AsyncWrite + Unpin>(&self, stream: &mut S) -> io::Result<()> {
        let mut bytes = [0; Self::MAX_SIZE];
        self.encode(&mut bytes.as_mut_slice());
        stream.write_all(&bytes[..self.size()]).await
    }
}

fn wire_width(first: u8) -> usize {
    1 << (first >> 6)
}

impl From<VarInt> for u64 {
    fn from(value: VarInt) -> Self {
        value.into_inner()
    }
}

impl From<u8> for VarInt {
    fn from(value: u8) -> Self {
        Self::from_u32(value.into())
    }
}

impl From<u16> for VarInt {
    fn from(value: u16) -> Self {
        Self::from_u32(value.into())
    }
}

impl From<u32> for VarInt {
    fn from(value: u32) -> Self {
        Self::from_u32(value)
    }
}

impl TryFrom<u64> for VarInt {
    type Error = VarIntBoundsExceeded;

    fn try_from(value: u64) -> Result<Self, Self::Error> {
        Self::from_u64(value)
    }
}

impl TryFrom<u128> for VarInt {
    type Error = VarIntBoundsExceeded;

    fn try_from(value: u128) -> Result<Self, Self::Error> {
        Self::from_u64(u64::try_from(value).map_err(|_| VarIntBoundsExceeded)?)
    }
}

impl TryFrom<usize> for VarInt {
    type Error = VarIntBoundsExceeded;

    fn try_from(value: usize) -> Result<Self, Self::Error> {
        Self::try_from(value as u128)
    }
}

impl fmt::Display for VarInt {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&self.0, f)
    }
}

impl fmt::Debug for VarInt {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(&self.0, f)
    }
}

/// An unsigned value exceeds the 62-bit protocol limit.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("value too large for varint encoding")]
pub struct VarIntBoundsExceeded;

/// The length prefix requires more bytes than the input contains.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("unexpected end of buffer")]
pub struct VarIntUnexpectedEnd;
