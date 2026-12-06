use wasm_bindgen_test::*;

wasm_bindgen_test_configure!(run_in_browser);

#[wasm_bindgen_test(async)]
async fn bidirectional_stream_matches_native_behavior() {
    let client = websock_wasm_mux::ClientBuilder::new().build();
    let session = client
        .connect("ws://127.0.0.1:32124")
        .await
        .expect("connect mux endpoint");
    let (send, mut recv) = session.open_bi().expect("open bi stream");

    send.write_all(b"browser-mux").await.expect("write request");
    send.finish().await.expect("finish request");

    let mut response = Vec::new();
    while let Some(chunk) = recv.read_chunk(1024).await.expect("read response") {
        response.extend_from_slice(&chunk);
    }
    assert_eq!(response, b"browser-mux");
    session.shutdown().await.expect("shutdown mux session");
}

#[wasm_bindgen_test(async)]
async fn batch_boundary_preserves_the_dequeued_next_frame() {
    let limits = websock_wasm_mux::Limits {
        max_stream_data_per_frame: 64,
        max_batch_bytes: 100,
        ..Default::default()
    };
    let client = websock_wasm_mux::ClientBuilder::new()
        .limits(limits)
        .build();
    let session = client.connect("ws://127.0.0.1:32124").await.unwrap();
    let (send, mut recv) = session.open_bi().unwrap();
    let expected: Vec<u8> = (0..2000).map(|n| (n % 251) as u8).collect();
    send.write_all(&expected).await.unwrap();
    send.finish().await.unwrap();
    let mut actual = Vec::new();
    while let Some(chunk) = recv.read_chunk(128).await.unwrap() {
        actual.extend_from_slice(&chunk);
    }
    assert_eq!(actual, expected);
    session.shutdown().await.unwrap();
}

#[wasm_bindgen_test]
fn frame_lengths_must_fit_the_containing_message_on_wasm32() {
    use bytes::BytesMut;
    use websock_mux_proto::{Frame, FrameDecodeError, VarInt};
    for header in [&[2_u8, 0, 0][..], &[5, 0]] {
        let mut frame = BytesMut::from(header);
        VarInt::from_u64(1_u64 << 32).unwrap().encode(&mut frame);
        assert!(matches!(
            Frame::decode(&mut frame),
            Err(FrameDecodeError::UnexpectedEnd)
        ));
    }
}

#[wasm_bindgen_test(async)]
async fn alternate_negotiated_protocol_is_rejected() {
    let client = websock_wasm_mux::ClientBuilder::new()
        .with_options(websock_proto::ConnectOptions {
            protocols: vec!["other".into()],
            ..Default::default()
        })
        .build();
    assert!(matches!(
        client.connect("ws://127.0.0.1:32123/other-protocol").await,
        Err(websock_proto::Error::Protocol(_))
    ));
}

#[wasm_bindgen_test(async)]
async fn native_echo_peer_propagates_a_reset_without_closing_the_session() {
    let client = websock_wasm_mux::ClientBuilder::new().build();
    let session = client.connect("ws://127.0.0.1:32124").await.unwrap();
    let (send, mut recv) = session.open_bi().unwrap();
    send.write_all(b"abc").await.unwrap();
    send.reset(42).await.unwrap();
    let mut prefix = Vec::new();
    loop {
        match recv.read_chunk(1).await {
            Ok(Some(chunk)) => prefix.extend_from_slice(&chunk),
            Err(websock_proto::Error::StreamReset(42)) => break,
            other => panic!("expected echoed bytes or reset: {other:?}"),
        }
    }
    assert_eq!(prefix, b"abc");
    let (send, mut recv) = session.open_bi().unwrap();
    send.finish().await.unwrap();
    assert!(recv.read_chunk(1).await.unwrap().is_none());
    session.shutdown().await.unwrap();
}
