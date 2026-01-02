#![no_std]

//! A single-producer single-consumer (SPSC) lock-free ring buffer.
//!
//! This crate provides an efficient, lock-free ring buffer for communicating between
//! a single producer thread and a single consumer thread. It uses atomic operations to
//! ensure memory safety without heavy locks.
//!
//! The buffer size must be a power of two.
//!
//! # Static Initialization
//!
//! This crate is designed to be friendly to `no_std` environments and can be statically
//! initialized.
//!
//! ```
//! use loopq::Buffer;
//!
//! static BUFFER: Buffer<1024> = Buffer::new();
//!
//! fn main() {
//!     let mut producer = BUFFER.producer();
//!     let mut consumer = BUFFER.consumer();
//!     
//!     let mut w = producer.writable_bytes();
//!     w[0] = 123;
//!     w.commit(1);
//!
//!     let r = consumer.readable_bytes();
//!     assert_eq!(r[0], 123);
//!     r.consume(1);
//! }
//! ```
//!
//! # Examples
//!
//! ```
//! use loopq::Buffer;
//!
//! let buffer = Buffer::<1024>::new();
//! let mut producer = buffer.producer();
//! let mut consumer = buffer.consumer();
//!
//! let mut w = producer.writable_bytes();
//! w[0] = 42;
//! w.commit(1);
//!
//! let r = consumer.readable_bytes();
//! assert_eq!(r[0], 42);
//! ```

#[cfg(test)]
extern crate std;

#[cfg(not(loom))]
mod sync {
    pub use core::cell::UnsafeCell;
    pub use portable_atomic::{AtomicBool, AtomicUsize, Ordering};
}

#[cfg(loom)]
mod sync {
    pub use loom::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    pub use std::cell::UnsafeCell;
}

#[cfg(feature = "embassy")]
pub mod embassy;

#[cfg(feature = "tokio")]
pub mod tokio;

use core::ops::{Deref, DerefMut};
use sync::{AtomicBool, AtomicUsize, Ordering, UnsafeCell};

/// A lock-free ring buffer.
///
/// The buffer has a fixed capacity `N` which must be a power of two.
/// It tracks the read and write positions using atomic counters.
#[derive(Debug)]
pub struct Buffer<const N: usize> {
    producer_taken: AtomicBool,
    consumer_taken: AtomicBool,

    // free running indexes.
    start: AtomicUsize,
    end: AtomicUsize,

    buffer: UnsafeCell<[u8; N]>,
}

unsafe impl<const N: usize> Sync for Buffer<N> {}

impl<const N: usize> Buffer<N> {
    /// Creates a new empty `Buffer`.
    ///
    /// # Panics
    ///
    /// Panics if `N` is not a power of two.
    #[cfg(not(loom))]
    pub const fn new() -> Self {
        const {
            assert!(
                N.is_power_of_two(),
                "The size of the buffer must be a power of two"
            );
        }
        Self {
            producer_taken: AtomicBool::new(false),
            consumer_taken: AtomicBool::new(false),
            start: AtomicUsize::new(0),
            end: AtomicUsize::new(0),
            buffer: UnsafeCell::new([0; N]),
        }
    }

    /// Creates a new empty `Buffer`.
    ///
    /// # Panics
    ///
    /// Panics if `N` is not a power of two.
    #[cfg(loom)]
    pub fn new() -> Self {
        assert!(
            N.is_power_of_two(),
            "The size of the buffer must be a power of two"
        );
        Self {
            producer_taken: AtomicBool::new(false),
            consumer_taken: AtomicBool::new(false),
            start: AtomicUsize::new(0),
            end: AtomicUsize::new(0),
            buffer: UnsafeCell::new([0; N]),
        }
    }

    /// Returns a producer handle for this buffer.
    ///
    /// The producer handles writing data into the buffer.
    ///
    /// # Panics
    ///
    /// Panics if a producer has already been created and not dropped.
    pub fn producer(&self) -> Producer<'_, N> {
        Producer::new(self)
    }

    /// Returns a consumer handle for this buffer.
    ///
    /// The consumer handles reading data from the buffer.
    ///
    /// # Panics
    ///
    /// Panics if a consumer has already been created and not dropped.
    pub fn consumer(&self) -> Consumer<'_, N> {
        Consumer::new(self)
    }

    /// Returns `true` if the buffer is full.
    pub fn is_full(&self) -> bool {
        N == self.len()
    }

    /// Returns `true` if the buffer is empty.
    pub fn is_empty(&self) -> bool {
        self.start.load(Ordering::Relaxed) == self.end.load(Ordering::Relaxed)
    }

    /// Returns the number of bytes currently in the buffer.
    pub fn len(&self) -> usize {
        self.end.load(Ordering::Relaxed) - self.start.load(Ordering::Relaxed)
    }
}

impl<const N: usize> Default for Buffer<N> {
    fn default() -> Self {
        Self::new()
    }
}

/// A handle for reading from the buffer.
pub struct Consumer<'a, const N: usize> {
    buffer: &'a Buffer<N>,
}
impl<'a, const N: usize> Consumer<'a, N> {
    fn new(buffer: &'a Buffer<N>) -> Self {
        assert!(
            !buffer.consumer_taken.swap(true, Ordering::Acquire),
            "Consumer is already taken"
        );
        Consumer { buffer }
    }

    /// Returns the number of bytes available to read.
    pub fn bytes_available(&self) -> usize {
        self.buffer.len()
    }

    /// Returns a `ReadableBytes` handle granting access to the next contiguous slice of data.
    ///
    /// This may not return all available bytes if the data wraps around the end of the buffer.
    /// In that case, you will need to consume the returned bytes and call this again to get the rest.
    pub fn readable_bytes(&mut self) -> ReadableBytes<'_, N> {
        let start = self.buffer.start.load(Ordering::Relaxed);
        let end = self.buffer.end.load(Ordering::Acquire);

        let start_idx = start % N;
        let end_idx = end % N;

        let len = if end == start {
            0
        } else if start_idx < end_idx {
            end_idx - start_idx
        } else {
            N - start_idx
        };
        let buffer_ptr = self.buffer.buffer.get() as *const u8;
        let readable_bytes = unsafe { core::slice::from_raw_parts(buffer_ptr.add(start_idx), len) };

        ReadableBytes {
            buffer: self.buffer,
            readable_bytes,
        }
    }

    /// Discards all currently available data in the buffer.
    pub fn discard_all(&mut self) {
        self.buffer
            .start
            .store(self.buffer.end.load(Ordering::Relaxed), Ordering::Release)
    }
}
impl<'a, const N: usize> Drop for Consumer<'a, N> {
    fn drop(&mut self) {
        assert!(self.buffer.consumer_taken.swap(false, Ordering::Release));
    }
}
/// A guard granting access to a contiguous slice of readable bytes.
pub struct ReadableBytes<'a, const N: usize> {
    buffer: &'a Buffer<N>,
    readable_bytes: &'a [u8],
}
impl<'a, const N: usize> ReadableBytes<'a, N> {
    /// Consumes the specified amount of bytes from the buffer.
    ///
    /// # Panics
    ///
    /// Panics if `amt` is greater than the length of the slice.
    pub fn consume(self, amt: usize) {
        if amt == 0 {
            return;
        }
        assert!(amt <= self.readable_bytes.len());
        // fetch_add uses wrapping arithmetic, which is required.
        self.buffer.start.fetch_add(amt, Ordering::Release);
    }

    /// Consumes all bytes in this slice.
    pub fn consume_all(self) {
        self.buffer
            .start
            .fetch_add(self.readable_bytes.len(), Ordering::Release);
    }
}
impl<'a, const N: usize> Deref for ReadableBytes<'a, N> {
    type Target = [u8];
    fn deref(&self) -> &Self::Target {
        self.readable_bytes
    }
}

/// A handle for writing to the buffer.
pub struct Producer<'a, const N: usize> {
    buffer: &'a Buffer<N>,
}
impl<'a, const N: usize> Producer<'a, N> {
    fn new(buffer: &'a Buffer<N>) -> Self {
        assert!(
            !buffer.producer_taken.swap(true, Ordering::Acquire),
            "Producer is already taken"
        );
        Producer { buffer }
    }

    /// Returns the number of bytes available to write.
    pub fn bytes_available(&self) -> usize {
        N - self.buffer.len()
    }

    /// Returns a `WritableBytes` handle granting access to the next contiguous slice of free space.
    ///
    /// This may not return all available space if the free space wraps around the end of the buffer.
    /// In that case, you will need to commit the returned bytes and call this again to get the rest.
    pub fn writable_bytes(&mut self) -> WritableBytes<'_, N> {
        let start = self.buffer.start.load(Ordering::Acquire);
        let end = self.buffer.end.load(Ordering::Relaxed);

        let start_idx = start % N;
        let end_idx = end % N;

        let len = if end - start == N {
            0
        } else if end_idx < start_idx {
            start_idx - end_idx
        } else {
            N - end_idx
        };

        let buffer_ptr = self.buffer.buffer.get() as *mut u8;
        let writable_bytes =
            unsafe { core::slice::from_raw_parts_mut(buffer_ptr.add(end_idx), len) };
        WritableBytes {
            buffer: self.buffer,
            writable_bytes,
        }
    }
}
impl<'a, const N: usize> Drop for Producer<'a, N> {
    fn drop(&mut self) {
        assert!(self.buffer.producer_taken.swap(false, Ordering::Release));
    }
}
/// A guard granting access to a contiguous slice of writable memory.
pub struct WritableBytes<'a, const N: usize> {
    buffer: &'a Buffer<N>,
    writable_bytes: &'a mut [u8],
}
impl<'a, const N: usize> WritableBytes<'a, N> {
    /// Commits the specified amount of bytes to the buffer, making them available to the consumer.
    ///
    /// # Panics
    ///
    /// Panics if `amt` is greater than the length of the slice.
    pub fn commit(self, amt: usize) {
        if amt == 0 {
            return;
        }
        assert!(amt <= self.writable_bytes.len());
        // fetch_add uses wrapping arithmetic, which is required.
        self.buffer.end.fetch_add(amt, Ordering::Release);
    }
}
impl<'a, const N: usize> Deref for WritableBytes<'a, N> {
    type Target = [u8];
    fn deref(&self) -> &Self::Target {
        self.writable_bytes
    }
}
impl<'a, const N: usize> DerefMut for WritableBytes<'a, N> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        self.writable_bytes
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn push_pop() {
        let rb: Buffer<4> = Buffer::new();
        let mut producer = rb.producer();
        let mut consumer = rb.consumer();

        assert_eq!(consumer.bytes_available(), 0);

        // write 3 entries.
        assert_eq!(producer.bytes_available(), 4);
        let mut writable_bytes = producer.writable_bytes();
        assert_eq!(writable_bytes.len(), 4);
        writable_bytes[..3].copy_from_slice(&[0, 1, 2]);
        writable_bytes.commit(3);

        // consume 2 entries.
        assert_eq!(consumer.bytes_available(), 3);
        let readable_bytes = consumer.readable_bytes();
        assert_eq!(&*readable_bytes, [0, 1, 2]);
        readable_bytes.consume(2);
        let readable_bytes = consumer.readable_bytes();
        assert_eq!(&*readable_bytes, &[2]);

        // write 3 entries.
        // The writes will wrap around and require two commits.
        assert_eq!(producer.bytes_available(), 3);
        let mut writable_bytes = producer.writable_bytes();
        assert_eq!(writable_bytes.len(), 1);
        writable_bytes.copy_from_slice(&[3]);
        writable_bytes.commit(1);
        let mut writable_bytes = producer.writable_bytes();
        assert_eq!(writable_bytes.len(), 2);
        writable_bytes.copy_from_slice(&[4, 5]);
        writable_bytes.commit(2);
        assert_eq!(producer.bytes_available(), 0);

        // consume 3 entries.
        // The reads will wrap around and require two consumes.
        assert_eq!(consumer.bytes_available(), 4);
        let readable_bytes = consumer.readable_bytes();
        assert_eq!(&*readable_bytes, &[2, 3]);
        readable_bytes.consume(2);
        let readable_bytes = consumer.readable_bytes();
        assert_eq!(&*readable_bytes, &[4, 5]);
        readable_bytes.consume(2);
    }

    #[test]
    fn capacity_and_len() {
        let rb: Buffer<4> = Buffer::new();
        let mut producer = rb.producer();
        let mut consumer = rb.consumer();

        assert_eq!(rb.len(), 0);
        assert!(rb.is_empty());
        assert!(!rb.is_full());

        let mut w = producer.writable_bytes();
        w[..2].copy_from_slice(&[1, 2]);
        w.commit(2);

        assert_eq!(rb.len(), 2);
        assert!(!rb.is_empty());
        assert!(!rb.is_full());

        let mut w = producer.writable_bytes();
        w[..2].copy_from_slice(&[3, 4]);
        w.commit(2);

        assert_eq!(rb.len(), 4);
        assert!(!rb.is_empty());
        assert!(rb.is_full());

        consumer.readable_bytes().consume(4);
        assert_eq!(rb.len(), 0);
        assert!(rb.is_empty());
    }

    #[test]
    fn split_grant_wrapping() {
        let rb: Buffer<4> = Buffer::new();
        let mut producer = rb.producer();
        let mut consumer = rb.consumer();

        // Fill buffer
        let mut w = producer.writable_bytes();
        w.copy_from_slice(&[1, 2, 3, 4]);
        w.commit(4);

        // Consume 2 to advance start index
        consumer.readable_bytes().consume(2);

        // buffer: [?, ?, 3, 4], start=2, end=4 (mod 4: start=2, end=0)

        // Write 2 more, should wrap
        // producer sees 2 bytes available.
        // But contiguous space at end is at index 0..2
        // wait, start=2, end=4. len=2. N=4.
        // indices: 0, 1, 2, 3.
        // start points to 2. end points to 0 (wrapped).
        // available for write: 2. Slices: [0, 1].

        let mut w = producer.writable_bytes();
        assert_eq!(w.len(), 2);
        w.copy_from_slice(&[5, 6]);
        w.commit(2);

        // buffer now: [5, 6, 3, 4]
        // start=2 (points to 3)
        // end=6 (mod 4 = 2)
        // full.

        // Read 4 bytes. Should be split: [3, 4] then [5, 6]
        let r = consumer.readable_bytes();
        assert_eq!(&*r, &[3, 4]);
        r.consume(2);

        let r = consumer.readable_bytes();
        assert_eq!(&*r, &[5, 6]);
    }

    #[test]
    #[should_panic(expected = "Producer is already taken")]
    fn producer_consumer_exclusion() {
        let rb: Buffer<4> = Buffer::new();
        let _p1 = rb.producer();
        let _p2 = rb.producer();
    }

    #[test]
    #[should_panic(expected = "Consumer is already taken")]
    fn consumer_exclusion() {
        let rb: Buffer<4> = Buffer::new();
        let _c1 = rb.consumer();
        let _c2 = rb.consumer();
    }

    #[test]
    fn zero_swallow() {
        let rb: Buffer<4> = Buffer::new();
        let mut producer = rb.producer();
        let mut consumer = rb.consumer();

        let w = producer.writable_bytes();
        w.commit(0);
        assert_eq!(rb.len(), 0);

        let mut w = producer.writable_bytes();
        w[0] = 1;
        w.commit(1);
        assert_eq!(rb.len(), 1);

        let r = consumer.readable_bytes();
        r.consume(0);
        assert_eq!(rb.len(), 1);
    }
}
