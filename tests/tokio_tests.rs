#![cfg(feature = "tokio")]

use loopq::tokio::AsyncBuffer;
use tokio::time::{Duration, sleep};

#[tokio::test]
async fn test_async_blocking() {
    let buffer = AsyncBuffer::<4>::new();
    let mut producer = buffer.producer();
    let mut consumer = buffer.consumer();

    let p_fut = async {
        let mut w = producer.writable_bytes().await;
        // Write 4 bytes
        w[0] = 1;
        w[1] = 2;
        w[2] = 3;
        w[3] = 4;
        w.commit(4);

        // Buffer is full. Next write should block.
        // We'll write one more byte after a delay to ensure it blocked.
        let mut w = producer.writable_bytes().await;
        w[0] = 5;
        w.commit(1);
    };

    let c_fut = async {
        // Wait a bit to let producer fill the buffer
        sleep(Duration::from_millis(50)).await;

        let r = consumer.readable_bytes().await;
        assert_eq!(r.len(), 4);
        assert_eq!(r[0], 1);
        r.consume(4);

        // Now the producer should unblock and write the 5th byte
        let r = consumer.readable_bytes().await;
        assert_eq!(r.len(), 1);
        assert_eq!(r[0], 5);
        r.consume(1);
    };

    tokio::join!(p_fut, c_fut);
}

#[tokio::test]
async fn test_try_methods() {
    let buffer = AsyncBuffer::<4>::new();
    let mut producer = buffer.producer();
    let mut consumer = buffer.consumer();

    // Buffer is empty
    assert!(consumer.try_readable_bytes().is_empty());
    assert_eq!(consumer.bytes_available(), 0);
    assert_eq!(producer.bytes_available(), 4);

    let mut w = producer.try_writable_bytes();
    assert!(!w.is_empty());
    assert_eq!(w.len(), 4);
    w[0] = 10;
    w[1] = 11;
    w[2] = 12;
    w[3] = 13;
    w.commit(4);

    // Buffer is full
    assert!(producer.try_writable_bytes().is_empty());
    assert_eq!(producer.bytes_available(), 0);
    assert_eq!(consumer.bytes_available(), 4);

    let r = consumer.try_readable_bytes();
    assert!(!r.is_empty());
    assert_eq!(r.len(), 4);
    assert_eq!(r[0], 10);
    r.consume(4);

    // Buffer is empty again
    assert!(consumer.try_readable_bytes().is_empty());
    assert!(!producer.try_writable_bytes().is_empty());
    assert_eq!(producer.bytes_available(), 4);
    assert_eq!(consumer.bytes_available(), 0);
}

#[tokio::test]
async fn test_discard_all() {
    let buffer = AsyncBuffer::<4>::new();
    let mut producer = buffer.producer();
    let mut consumer = buffer.consumer();

    let mut w = producer.writable_bytes().await;
    w[0] = 1;
    w[1] = 2;
    w.commit(2);

    assert_eq!(consumer.bytes_available(), 2);
    consumer.discard_all();
    assert_eq!(consumer.bytes_available(), 0);
    assert_eq!(producer.bytes_available(), 4);
}
