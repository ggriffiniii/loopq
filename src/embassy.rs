use core::future::Future;
use core::pin::Pin;
use core::task::{Context, Poll};
use embassy_sync::waitqueue::AtomicWaker;

use crate::{Buffer, Consumer, Producer, ReadableBytes, WritableBytes};

/// A single-producer single-consumer (SPSC) lock-free ring buffer for async contexts.
///
/// This buffer allows a single producer task and a single consumer task to communicate
/// efficiently using a fixed-size memory buffer. It is designed to work seamlessly with
/// the `embassy` ecosystem, utilizing `AtomicWaker` for efficient task notification.
///
/// The buffer size `N` must be a power of two.
///
/// # Logic
///
/// *   **Lock-Free**: Operations are lock-free and wait-free (for non-blocking checks),
///     utilizing atomic operations to manage the read and write pointers.
/// *   **Async Support**: The `writable_bytes` and `readable_bytes` methods on the
///     producer and consumer respectively are `async` and will efficiently wait (sleep)
///     until space or data becomes available.
///
/// # Examples
///
/// ```rust
/// use loopq::embassy::AsyncBuffer;
///
/// // Create a statically initialized buffer with size 16 (must be power of two)
/// static BUFFER: AsyncBuffer<16> = AsyncBuffer::new();
///
/// async fn main() {
///     let mut producer = BUFFER.producer();
///     let mut consumer = BUFFER.consumer();
///
///     // Producer task
///     let producer_fut = async {
///         let mut w = producer.writable_bytes().await;
///         w[0] = 42;
///         w.commit(1);
///     };
///
///     // Consumer task
///     let consumer_fut = async {
///         let r = consumer.readable_bytes().await;
///         assert_eq!(r[0], 42);
///         r.consume(1);
///     };
///
///     futures::join!(producer_fut, consumer_fut);
/// }
/// ```
pub struct AsyncBuffer<const N: usize> {
    buffer: Buffer<N>,
    read_waker: AtomicWaker,
    write_waker: AtomicWaker,
}

impl<const N: usize> AsyncBuffer<N> {
    /// Creates a new, empty `AsyncBuffer`.
    ///
    /// The buffer must have a size `N` that is a power of two.
    pub const fn new() -> Self {
        Self {
            buffer: Buffer::new(),
            read_waker: AtomicWaker::new(),
            write_waker: AtomicWaker::new(),
        }
    }

    /// Creates a split producer handle for the buffer.
    ///
    /// The producer has exclusive write access to the buffer.
    ///
    /// # Panics
    ///
    /// Panics if a producer has already been created.
    pub fn producer(&self) -> AsyncProducer<'_, N> {
        AsyncProducer {
            producer: self.buffer.producer(),
            read_waker: &self.read_waker,
            write_waker: &self.write_waker,
        }
    }

    /// Creates a split consumer handle for the buffer.
    ///
    /// The consumer has exclusive read access to the buffer.
    ///
    /// # Panics
    ///
    /// Panics if a consumer has already been created.
    pub fn consumer(&self) -> AsyncConsumer<'_, N> {
        AsyncConsumer {
            consumer: self.buffer.consumer(),
            read_waker: &self.read_waker,
            write_waker: &self.write_waker,
        }
    }
}

impl<const N: usize> Default for AsyncBuffer<N> {
    fn default() -> Self {
        Self::new()
    }
}

/// An async handle for writing to the buffer.
///
/// Only one producer can exist at a time.
pub struct AsyncProducer<'a, const N: usize> {
    producer: Producer<'a, N>,
    read_waker: &'a AtomicWaker,
    write_waker: &'a AtomicWaker,
}

impl<'a, const N: usize> AsyncProducer<'a, N> {
    /// Waits for space to become available in the buffer and returns a writable slice.
    ///
    /// This method will suspend the current task if the buffer is full.
    /// When space becomes available, the task will be woken.
    ///
    /// The returned `AsyncWritableBytes` guard allows writing to the contiguous
    /// free space. Note that if the free space wraps around the end of the
    /// buffer, this method may return a slice smaller than the total available
    /// space. You should commit bytes and call this method again to fill the rest.
    pub async fn writable_bytes(&mut self) -> AsyncWritableBytes<'_, N> {
        WaitForSpace {
            producer: &self.producer,
            write_waker: self.write_waker,
        }
        .await;

        let w = self.producer.writable_bytes();
        AsyncWritableBytes {
            inner: w,
            read_waker: self.read_waker,
        }
    }

    /// Attempts to acquire a writable slice without blocking.
    ///
    /// Returns a guard with an empty slice if the buffer is full.
    pub fn try_writable_bytes(&mut self) -> AsyncWritableBytes<'_, N> {
        let w = self.producer.writable_bytes();
        AsyncWritableBytes {
            inner: w,
            read_waker: self.read_waker,
        }
    }

    /// Returns the number of bytes available to write.
    pub fn bytes_available(&self) -> usize {
        self.producer.bytes_available()
    }
}

struct WaitForSpace<'a, const N: usize> {
    producer: &'a Producer<'a, N>,
    write_waker: &'a AtomicWaker,
}

impl<'a, const N: usize> Future for WaitForSpace<'a, N> {
    type Output = ();
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        if self.producer.bytes_available() > 0 {
            return Poll::Ready(());
        }
        self.write_waker.register(cx.waker());
        if self.producer.bytes_available() > 0 {
            return Poll::Ready(());
        }
        Poll::Pending
    }
}

/// A guard for a contiguous slice of writable bytes in the async buffer.
///
/// Puts the `AsyncProducer` into a borrowed state. You can access the underlying
/// slice via `Deref`.
pub struct AsyncWritableBytes<'a, const N: usize> {
    inner: WritableBytes<'a, N>,
    read_waker: &'a AtomicWaker,
}

impl<'a, const N: usize> core::ops::Deref for AsyncWritableBytes<'a, N> {
    type Target = [u8];
    fn deref(&self) -> &Self::Target {
        &self.inner
    }
}

impl<'a, const N: usize> core::ops::DerefMut for AsyncWritableBytes<'a, N> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.inner
    }
}

impl<'a, const N: usize> AsyncWritableBytes<'a, N> {
    /// Commits the specified number of bytes to the buffer, making them
    /// visible to the consumer.
    ///
    /// This will also wake the consumer task if it is waiting for data.
    ///
    /// # Panics
    ///
    /// Panics if `amt` is greater than the size of this slice.
    pub fn commit(self, amt: usize) {
        self.inner.commit(amt);
        self.read_waker.wake();
    }
}

/// An async handle for reading from the buffer.
///
/// Only one consumer can exist at a time.
pub struct AsyncConsumer<'a, const N: usize> {
    consumer: Consumer<'a, N>,
    read_waker: &'a AtomicWaker,
    write_waker: &'a AtomicWaker,
}

impl<'a, const N: usize> AsyncConsumer<'a, N> {
    /// Waits for data to become available in the buffer and returns a readable slice.
    ///
    /// This method will suspend the current task if the buffer is empty.
    /// When data is written, the task will be woken.
    ///
    /// The returned `AsyncReadableBytes` guard allows reading from the contiguous
    /// data. Note that if the data wraps around the end of the buffer, this
    /// method may return a slice smaller than the total available data. You
    /// should consume bytes and call this method again to read the rest.
    pub async fn readable_bytes(&mut self) -> AsyncReadableBytes<'_, N> {
        WaitForData {
            consumer: &self.consumer,
            read_waker: self.read_waker,
        }
        .await;

        let r = self.consumer.readable_bytes();
        AsyncReadableBytes {
            inner: r,
            write_waker: self.write_waker,
        }
    }

    /// Attempts to acquire a readable slice without blocking.
    ///
    /// Returns a guard with an empty slice if the buffer is empty.
    pub fn try_readable_bytes(&mut self) -> AsyncReadableBytes<'_, N> {
        let r = self.consumer.readable_bytes();
        AsyncReadableBytes {
            inner: r,
            write_waker: self.write_waker,
        }
    }

    /// Returns the number of bytes available to read.
    pub fn bytes_available(&self) -> usize {
        self.consumer.bytes_available()
    }

    /// Discards all data currently in the buffer.
    ///
    /// This is equivalent to reading all data and ignoring it. It effectively
    /// resets the buffer to an empty state.
    ///
    /// This will wake the producer task if it is waiting for space.
    pub fn discard_all(&mut self) {
        self.consumer.discard_all();
        self.write_waker.wake();
    }
}

struct WaitForData<'a, const N: usize> {
    consumer: &'a Consumer<'a, N>,
    read_waker: &'a AtomicWaker,
}

impl<'a, const N: usize> Future for WaitForData<'a, N> {
    type Output = ();
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        if self.consumer.bytes_available() > 0 {
            return Poll::Ready(());
        }
        self.read_waker.register(cx.waker());
        if self.consumer.bytes_available() > 0 {
            return Poll::Ready(());
        }
        Poll::Pending
    }
}

/// A guard for a contiguous slice of readable bytes in the async buffer.
///
/// Puts the `AsyncConsumer` into a borrowed state. You can access the underlying
/// slice via `Deref`.
pub struct AsyncReadableBytes<'a, const N: usize> {
    inner: ReadableBytes<'a, N>,
    write_waker: &'a AtomicWaker,
}

impl<'a, const N: usize> core::ops::Deref for AsyncReadableBytes<'a, N> {
    type Target = [u8];
    fn deref(&self) -> &Self::Target {
        &self.inner
    }
}

impl<'a, const N: usize> AsyncReadableBytes<'a, N> {
    /// Marks the specified number of bytes as read, making the space available
    /// for writing again.
    ///
    /// This will also wake the producer task if it is waiting for space.
    ///
    /// # Panics
    ///
    /// Panics if `amt` is greater than the size of this slice.
    pub fn consume(self, amt: usize) {
        self.inner.consume(amt);
        self.write_waker.wake();
    }

    /// Consumes all bytes in this slice.
    ///
    /// This is a convenience method for `consume(self.len())`.
    pub fn consume_all(self) {
        self.inner.consume_all();
        self.write_waker.wake();
    }
}
