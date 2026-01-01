#![cfg(feature = "embassy")]

use loopq::embassy::AsyncBuffer;

#[test]
fn test_async_produce_consume() {
    let buffer = AsyncBuffer::<16>::new();

    futures::executor::block_on(async {
        let mut producer = buffer.producer();
        let mut consumer = buffer.consumer();

        // Write some data
        {
            let mut w = producer.writable_bytes().await;
            w[0] = 1;
            w[1] = 2;
            w.commit(2);
        }

        // Read data
        {
            let r = consumer.readable_bytes().await;
            assert_eq!(r[0], 1);
            assert_eq!(r[1], 2);
            r.consume(2);
        }
    });
}

#[test]
fn test_async_blocking() {
    let buffer = AsyncBuffer::<16>::new();

    futures::executor::block_on(async {
        let mut producer = buffer.producer();
        let mut consumer = buffer.consumer();

        futures::join!(
            async {
                // Fill buffer
                let mut w = producer.writable_bytes().await;
                // We request writable bytes, max 16.
                let len = w.len();
                assert!(len <= 16);
                // Fill what we have
                for i in 0..len {
                    w[i] = i as u8;
                }
                w.commit(len);

                // If we didn't fill 16, fill usage
                if len < 16 {
                    let mut w = producer.writable_bytes().await;
                    let len2 = w.len();
                    for i in 0..len2 {
                        w[i] = (i + len) as u8;
                    }
                    w.commit(len2);
                }

                // Now try to write one more byte. Should block until consumer consumes.
                let mut w = producer.writable_bytes().await;
                w[0] = 99;
                w.commit(1);
            },
            async {
                // Consume 16 bytes
                let mut consumed = 0;
                while consumed < 16 {
                    let r = consumer.readable_bytes().await;
                    let len = r.len();
                    r.consume(len);
                    consumed += len;
                }

                // Now consume the blocking write
                let r = consumer.readable_bytes().await;
                assert_eq!(r[0], 99);
                r.consume(1);
            }
        );
    });
}

#[test]
fn test_try_methods() {
    let buffer = AsyncBuffer::<4>::new();
    let mut producer = buffer.producer();
    let mut consumer = buffer.consumer();

    // Buffer is empty, write should succeed, read should be empty
    assert!(consumer.try_readable_bytes().is_empty());
    assert_eq!(producer.bytes_available(), 4);
    assert_eq!(consumer.bytes_available(), 0);

    let mut w = producer.try_writable_bytes();
    assert!(!w.is_empty());
    // Commit 4 bytes (fill buffer)
    assert_eq!(w.len(), 4);
    w[0] = 10;
    w[1] = 11;
    w[2] = 12;
    w[3] = 13;
    w.commit(4);

    // Buffer is full, write should be empty, read should succeed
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
