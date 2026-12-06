use bytes::{Buf, BytesMut};
use std::io::Cursor;

use websock_mux_proto::{VarInt, VarIntBoundsExceeded, VarIntUnexpectedEnd};

#[test]
fn varint_roundtrip_boundaries() {
    // (value, expected_encoded_size)
    let cases: &[(u64, usize)] = &[
        (0, 1),
        (1, 1),
        (63, 1),
        (64, 2),
        (16383, 2),
        (16384, 4),
        ((1u64 << 30) - 1, 4),
        (1u64 << 30, 8),
        ((1u64 << 62) - 1, 8),
    ];

    for &(value, expected_size) in cases {
        let v = VarInt::from_u64(value).unwrap();
        assert_eq!(v.size(), expected_size, "size mismatch for {}", value);

        let mut buf = BytesMut::new();
        v.encode(&mut buf);

        // encoded length should match
        assert_eq!(
            buf.len(),
            expected_size,
            "encoded length mismatch for {}",
            value
        );

        let mut cur = Cursor::new(buf.freeze());
        let decoded = VarInt::decode(&mut cur).unwrap();
        assert_eq!(
            decoded.into_inner(),
            value,
            "roundtrip mismatch for {}",
            value
        );

        // should consume all
        assert_eq!(cur.position() as usize, expected_size);
    }
}

const WIRE_VALUES: &[(u64, &[u8])] = &[
    (37, &[0x25]),
    (15_293, &[0x7b, 0xbd]),
    (494_878_333, &[0x9d, 0x7f, 0x3e, 0x7d]),
    (
        151_288_809_941_952_652,
        &[0xc2, 0x19, 0x7c, 0x5e, 0xff, 0x14, 0xe8, 0x8c],
    ),
];

#[test]
fn wire_values_decode_across_buffer_boundaries() {
    for &(value, wire) in WIRE_VALUES {
        let integer = VarInt::try_from(value).unwrap();
        let mut encoded = BytesMut::new();
        integer.encode(&mut encoded);
        assert_eq!(&encoded[..], wire);
        for split in 0..=wire.len() {
            let mut input = wire[..split].chain(&wire[split..]).chain(&[0xab][..]);
            assert_eq!(VarInt::decode(&mut input), Ok(integer));
            assert_eq!(input.get_u8(), 0xab);
        }
        for end in 0..wire.len() {
            let mut input = &wire[..end];
            assert_eq!(VarInt::decode(&mut input), Err(VarIntUnexpectedEnd));
            assert_eq!(input.len(), end.saturating_sub(1));
        }
    }
}

#[test]
fn longer_encodings_decode_to_the_same_value() {
    for wire in [
        &[0x40, 0x25][..],
        &[0x80, 0, 0, 0x25],
        &[0xc0, 0, 0, 0, 0, 0, 0, 0x25],
    ] {
        assert_eq!(VarInt::decode(&mut &wire[..]), Ok(VarInt::from(37u8)));
    }
}

#[cfg(not(target_arch = "wasm32"))]
#[tokio::test]
async fn async_io_matches_wire_values() {
    let mut encoded = Vec::new();
    for &(value, _) in WIRE_VALUES {
        VarInt::try_from(value)
            .unwrap()
            .write(&mut encoded)
            .await
            .unwrap();
    }
    assert_eq!(
        encoded,
        WIRE_VALUES
            .iter()
            .flat_map(|&(_, wire)| wire.iter().copied())
            .collect::<Vec<_>>()
    );
    let mut input = &encoded[..];
    for &(value, _) in WIRE_VALUES {
        assert_eq!(VarInt::read(&mut input).await.unwrap().into_inner(), value);
    }
    assert!(input.is_empty());
}

#[test]
fn varint_rejects_too_large() {
    let too_large = 1u64 << 62;
    let err = VarInt::from_u64(too_large).unwrap_err();
    assert_eq!(err, VarIntBoundsExceeded);
}

#[cfg(not(target_arch = "wasm32"))]
#[tokio::test]
async fn async_varint_io_preserves_failures() {
    use std::io::ErrorKind;

    let (mut writer, reader) = tokio::io::duplex(8);
    drop(reader);
    assert_eq!(
        VarInt::MAX.write(&mut writer).await.unwrap_err().kind(),
        ErrorKind::BrokenPipe
    );
    assert_eq!(
        VarInt::read(&mut &[0xff][..]).await.unwrap_err().kind(),
        ErrorKind::UnexpectedEof
    );
}
