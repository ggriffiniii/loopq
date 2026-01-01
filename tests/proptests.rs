use loopq::Buffer;
use proptest::prelude::*;

proptest! {
    #[test]
    fn test_read_write_random_chunks(
        data in proptest::collection::vec(any::<u8>(), 0..10000),
        write_chunks in proptest::collection::vec(1usize..100, 0..1000),
        read_chunks in proptest::collection::vec(1usize..100, 0..1000),
    ) {
        let buffer = Buffer::<1024>::new();
        let mut producer = buffer.producer();
        let mut consumer = buffer.consumer();

        let mut data_to_write = data.as_slice();
        let mut write_chunk_iter = write_chunks.iter();
        let mut read_chunk_iter = read_chunks.iter();

        let mut final_read_data = Vec::with_capacity(data.len());

        while !data_to_write.is_empty() || !final_read_data.is_empty() {
            // Try to write
            if !data_to_write.is_empty() {
                if let Some(&chunk_size) = write_chunk_iter.next() {
                    let mut w = producer.writable_bytes();
                    let available = w.len();
                    let to_write = std::cmp::min(chunk_size, std::cmp::min(available, data_to_write.len()));

                    if to_write > 0 {
                        w[..to_write].copy_from_slice(&data_to_write[..to_write]);
                        w.commit(to_write);
                        data_to_write = &data_to_write[to_write..];
                    }
                } else {
                     // If we ran out of chunks but still have data, force write remaining provided space allows
                    let mut w = producer.writable_bytes();
                    let available = w.len();
                    let to_write = std::cmp::min(available, data_to_write.len());
                    if to_write > 0 {
                        w[..to_write].copy_from_slice(&data_to_write[..to_write]);
                        w.commit(to_write);
                        data_to_write = &data_to_write[to_write..];
                    }
                }
            }

            // Try to read
            if let Some(&chunk_size) = read_chunk_iter.next() {
                let r = consumer.readable_bytes();
                let available = r.len();
                 // Read as much we can up to chunk_size
                let to_read = std::cmp::min(chunk_size, available);
                if to_read > 0 {
                    final_read_data.extend_from_slice(&r[..to_read]);
                    r.consume(to_read);
                }
            } else {
                 // Drain remainder
                let r = consumer.readable_bytes();
                 let available = r.len();
                if available > 0 {
                    final_read_data.extend_from_slice(r.as_ref());
                    r.consume_all();
                }
            }

            // Break condition: written all data and read back all data
             if final_read_data.len() == data.len() {
                break;
            }

            // Safety break to prevent infinite loops if logic is flawed (proptest has timeouts but good to be explicit for logic errors)
            // Actually, if we are stuck (can't write, can't read), we should break.
            if  consumer.bytes_available() == 0 && producer.bytes_available() == 0 && !data_to_write.is_empty() {
                 // buffer full, but we have data to write.
                 // If we didn't read anything this loop, and we didn't write anything...
                 // But we have separate read/write attempts.
                 // Let's rely on the iteration.
            }
        }

        assert_eq!(final_read_data, data);
    }
}
