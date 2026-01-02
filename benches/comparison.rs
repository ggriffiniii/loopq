use criterion::{Criterion, Throughput, black_box, criterion_group, criterion_main};
use pprof::criterion::{Output, PProfProfiler};

const BUFFER_SIZE: usize = 1024;
const BATCH_SIZE: usize = 128;

fn loopq_bench(c: &mut Criterion) {
    let mut group = c.benchmark_group("SPSC");
    group.throughput(Throughput::Bytes(1));

    group.bench_function("loopq (1 byte)", |b| {
        let buffer = loopq::Buffer::<BUFFER_SIZE>::new();
        let mut p = buffer.producer();
        let mut c = buffer.consumer();

        b.iter(|| {
            let mut w = p.writable_bytes();
            w[0] = black_box(1);
            w.commit(1);

            let r = c.readable_bytes();
            black_box(r[0]);
            r.consume(1);
        });
    });

    group.bench_function("ringbuf (1 byte)", |b| {
        let buffer = ringbuf::StaticRb::<u8, BUFFER_SIZE>::default();
        let (mut p, mut c) = buffer.split();

        b.iter(|| {
            p.push(black_box(1)).unwrap();
            black_box(c.pop().unwrap());
        });
    });

    group.bench_function("rtrb (1 byte)", |b| {
        let (mut p, mut c) = rtrb::RingBuffer::<u8>::new(BUFFER_SIZE);

        b.iter(|| {
            p.push(black_box(1)).unwrap();
            black_box(c.pop().unwrap());
        });
    });

    group.bench_function("crossbeam (1 byte)", |b| {
        let queue = crossbeam_queue::ArrayQueue::<u8>::new(BUFFER_SIZE);

        b.iter(|| {
            queue.push(black_box(1)).unwrap();
            black_box(queue.pop().unwrap());
        });
    });

    group.bench_function("bbqueue (1 byte)", |b| {
        let bb: bbqueue::BBBuffer<BUFFER_SIZE> = bbqueue::BBBuffer::new();
        let (mut p, mut c) = bb.try_split().unwrap();

        b.iter(|| {
            let mut w = p.grant_exact(1).unwrap();
            w[0] = black_box(1);
            w.commit(1);

            let r = c.read().unwrap();
            black_box(r[0]);
            r.release(1);
        });
    });

    group.finish();
}

fn loopq_bench_batch(c: &mut Criterion) {
    let mut group = c.benchmark_group("SPSC Batch");
    group.throughput(Throughput::Bytes(BATCH_SIZE as u64));

    let data = [1u8; BATCH_SIZE];

    group.bench_function("loopq (batch)", |b| {
        let buffer = loopq::Buffer::<BUFFER_SIZE>::new();
        let mut p = buffer.producer();
        let mut c = buffer.consumer();

        b.iter(|| {
            let mut w = p.writable_bytes();
            let len = w.len().min(BATCH_SIZE);
            w[..len].copy_from_slice(&black_box(data)[..len]);
            w.commit(len);

            let r = c.readable_bytes();
            let len = r.len().min(BATCH_SIZE);
            r.consume(len);
        });
    });

    group.bench_function("ringbuf (batch)", |b| {
        let buffer = ringbuf::StaticRb::<u8, BUFFER_SIZE>::default();
        let (mut p, mut c) = buffer.split();

        b.iter(|| {
            p.push_slice(black_box(&data));
            c.skip(BATCH_SIZE);
        });
    });

    group.bench_function("rtrb (batch)", |b| {
        let (mut p, mut c) = rtrb::RingBuffer::<u8>::new(BUFFER_SIZE);

        b.iter(|| {
            let mut chunk = p.write_chunk(BATCH_SIZE).unwrap();
            let (first, second) = chunk.as_mut_slices();
            first.copy_from_slice(&black_box(data)[..first.len()]);
            if !second.is_empty() {
                second.copy_from_slice(&black_box(data)[first.len()..]);
            }
            chunk.commit_all();

            let chunk = c.read_chunk(BATCH_SIZE).unwrap();
            chunk.commit_all();
        });
    });

    group.bench_function("bbqueue (batch)", |b| {
        let bb: bbqueue::BBBuffer<BUFFER_SIZE> = bbqueue::BBBuffer::new();
        let (mut p, mut c) = bb.try_split().unwrap();

        b.iter(|| {
            let mut w = p.grant_exact(BATCH_SIZE).unwrap();
            w.copy_from_slice(black_box(&data));
            w.commit(BATCH_SIZE);

            let r = c.read().unwrap();
            r.release(BATCH_SIZE);
        });
    });

    group.finish();
}

fn bench_config() -> Criterion {
    Criterion::default().with_profiler(PProfProfiler::new(100, Output::Flamegraph(None)))
}

criterion_group! {
    name = benches;
    config = bench_config();
    targets = loopq_bench, loopq_bench_batch
}
criterion_main!(benches);
