#![cfg(loom)]

use loom::thread;
use loopq::Buffer;
use std::sync::Arc;

#[test]
fn loom_spsc_verify() {
    loom::model(|| {
        let buffer = Arc::new(Buffer::<2>::new());
        let p_buf = buffer.clone();
        let c_buf = buffer.clone();

        let t1 = thread::spawn(move || {
            let mut producer = p_buf.producer();
            // Write 1, 2, 3
            for i in 1..=3 {
                loop {
                    let mut w = producer.writable_bytes();
                    if !w.is_empty() {
                        w[0] = i;
                        w.commit(1);
                        break;
                    }
                    thread::yield_now();
                }
            }
        });

        let t2 = thread::spawn(move || {
            let mut consumer = c_buf.consumer();
            let mut v = Vec::new();
            while v.len() < 3 {
                let mut r = consumer.readable_bytes();
                if !r.is_empty() {
                    v.push(r[0]);
                    r.consume(1);
                } else {
                    thread::yield_now();
                }
            }
            assert_eq!(v, vec![1, 2, 3]);
        });

        t1.join().unwrap();
        t2.join().unwrap();
    });
}
