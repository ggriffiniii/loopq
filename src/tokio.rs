use core::ops::{Deref, DerefMut};
use tokio::sync::Notify;

use crate::{Buffer, Consumer, Producer, ReadableBytes, WritableBytes};

/// A single-producer single-consumer (SPSC) lock-free ring buffer for Tokio async contexts.
///
/// This buffer allows a single producer task and a single consumer task to communicate
/// efficiently using a fixed-size memory buffer. It is designed to work seamlessly with
/// the `tokio` runtime, utilizing `Notify` for task notification.
///
/// The buffer size `N` must be a power of two.
pub struct AsyncBuffer<const N: usize> {
    buffer: Buffer<N>,
    read_notify: Notify,
    write_notify: Notify,
}

impl<const N: usize> AsyncBuffer<N> {
    /// Creates a new, empty `AsyncBuffer`.
    ///
    /// The buffer must have a size `N` that is a power of two.
    pub const fn new() -> Self {
        Self {
            buffer: Buffer::new(),
            read_notify: Notify::const_new(),
            write_notify: Notify::const_new(),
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
            read_notify: &self.read_notify,
            write_notify: &self.write_notify,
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
            read_notify: &self.read_notify,
            write_notify: &self.write_notify,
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
    read_notify: &'a Notify,
    write_notify: &'a Notify,
}

impl<'a, const N: usize> AsyncProducer<'a, N> {
    /// Waits for space to become available in the buffer and returns a writable slice.
    ///
    /// This method will suspend the current task if the buffer is full.
    /// When space becomes available, the task will be woken.
    pub async fn writable_bytes(&mut self) -> AsyncWritableBytes<'_, N> {
        loop {
            if self.producer.bytes_available() > 0 {
                break;
            }
            self.write_notify.notified().await;
        }

        let w = self.producer.writable_bytes();
        AsyncWritableBytes {
            inner: w,
            read_notify: self.read_notify,
        }
    }

    /// Attempts to acquire a writable slice without blocking.
    ///
    /// Returns a guard with an empty slice if the buffer is full.
    pub fn try_writable_bytes(&mut self) -> AsyncWritableBytes<'_, N> {
        let w = self.producer.writable_bytes();
        AsyncWritableBytes {
            inner: w,
            read_notify: self.read_notify,
        }
    }

    /// Returns the number of bytes available to write.
    pub fn bytes_available(&self) -> usize {
        self.producer.bytes_available()
    }
}

/// A guard for a contiguous slice of writable bytes in the async buffer.
pub struct AsyncWritableBytes<'a, const N: usize> {
    inner: WritableBytes<'a, N>,
    read_notify: &'a Notify,
}

impl<'a, const N: usize> Deref for AsyncWritableBytes<'a, N> {
    type Target = [u8];
    fn deref(&self) -> &Self::Target {
        &self.inner
    }
}

impl<'a, const N: usize> DerefMut for AsyncWritableBytes<'a, N> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.inner
    }
}

impl<'a, const N: usize> AsyncWritableBytes<'a, N> {
    /// Commits the specified number of bytes to the buffer, making them
    /// visible to the consumer.
    ///
    /// This will also wake the consumer task if it is waiting for data.
    pub fn commit(self, amt: usize) {
        self.inner.commit(amt);
        self.read_notify.notify_one();
    }
}

/// An async handle for reading from the buffer.
///
/// Only one consumer can exist at a time.
pub struct AsyncConsumer<'a, const N: usize> {
    consumer: Consumer<'a, N>,
    read_notify: &'a Notify,
    write_notify: &'a Notify,
}

impl<'a, const N: usize> AsyncConsumer<'a, N> {
    /// Waits for data to become available in the buffer and returns a readable slice.
    ///
    /// This method will suspend the current task if the buffer is empty.
    /// When data is written, the task will be woken.
    pub async fn readable_bytes(&mut self) -> AsyncReadableBytes<'_, N> {
        loop {
            if self.consumer.bytes_available() > 0 {
                break;
            }
            self.read_notify.notified().await;
        }

        let r = self.consumer.readable_bytes();
        AsyncReadableBytes {
            inner: r,
            write_notify: self.write_notify,
        }
    }

    /// Attempts to acquire a readable slice without blocking.
    ///
    /// Returns a guard with an empty slice if the buffer is empty.
    pub fn try_readable_bytes(&mut self) -> AsyncReadableBytes<'_, N> {
        let r = self.consumer.readable_bytes();
        AsyncReadableBytes {
            inner: r,
            write_notify: self.write_notify,
        }
    }

    /// Returns the number of bytes available to read.
    pub fn bytes_available(&self) -> usize {
        self.consumer.bytes_available()
    }

    /// Discards all data currently in the buffer.
    ///
    /// This will wake the producer task if it is waiting for space.
    pub fn discard_all(&mut self) {
        self.consumer.discard_all();
        self.write_notify.notify_one();
    }
}

/// A guard for a contiguous slice of readable bytes in the async buffer.
pub struct AsyncReadableBytes<'a, const N: usize> {
    inner: ReadableBytes<'a, N>,
    write_notify: &'a Notify,
}

impl<'a, const N: usize> Deref for AsyncReadableBytes<'a, N> {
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
    pub fn consume(self, amt: usize) {
        self.inner.consume(amt);
        self.write_notify.notify_one();
    }

    /// Consumes all bytes in this slice.
    pub fn consume_all(self) {
        self.inner.consume_all();
        self.write_notify.notify_one();
    }
}
