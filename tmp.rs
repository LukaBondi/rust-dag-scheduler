use std::collections::VecDeque;
use std::cell::UnsafeCell;
use std::mem::MaybeUninit;
use std::sync::atomic::{AtomicIsize, AtomicPtr, Ordering};

/// Result of a steal attempt.
#[derive(Debug, PartialEq)]
pub enum StealResult<T> {
    /// Successfully stole an item.
    Success(T),
    /// The deque was empty.
    Empty,
    /// Another thief won the race (try again or try someone else).
    Conflict,
}

/// A fixed-capacity circular buffer whose slots are individually
/// interior-mutable and may hold uninitialized memory.
///
/// `UnsafeCell` is required because multiple threads need to reach into
/// the same allocation: the owner writes, a thief reads.  Rust's aliasing
/// rules forbid that without `UnsafeCell`.
///
/// `MaybeUninit` is required because we allocate the backing array eagerly
/// but only initialize individual slots on `push`.  Reading an
/// uninitialized slot would be UB; the index arithmetic in the deque
/// operations ensures we never do that.
struct CircularBuffer<T> {
    cap: usize,
    slots: Box<[UnsafeCell<MaybeUninit<T>>]>,
}

impl<T> CircularBuffer<T> {
    fn new(cap: usize) -> Self {
        assert!(cap.is_power_of_two(), "capacity must be a power of two");
        // Build a Vec of uninitialized UnsafeCells, then freeze it as a Box<[…]>.
        let slots = (0..cap)
            .map(|_| UnsafeCell::new(MaybeUninit::uninit()))
            .collect::<Vec<_>>()
            .into_boxed_slice();
        Self { cap, slots }
    }

    /// Write `val` into slot `index % cap`.
    ///
    /// # Safety
    /// The caller must guarantee that no other thread is concurrently
    /// reading or writing this same slot.  In the deque this is upheld
    /// because:
    ///   - Only the owner calls `write`, and only for the slot at `bottom`.
    ///   - A slot at index `i` is "owned by the owner" while `top <= i < bottom`
    ///     has not yet been claimed by a thief CAS.  Since we write *before*
    ///     publishing the new `bottom` (with a Release store), no thief can
    ///     observe the slot until after the write completes.
    unsafe fn write(&self, index: isize, val: T) {
        let slot = self.slot(index);
        (*slot).write(val);
    }

    /// Read (and move out) the value at slot `index % cap`.
    ///
    /// # Safety
    /// The caller must guarantee:
    ///   1. The slot was previously initialized by a `write`.
    ///   2. No other thread will read or write the same slot concurrently.
    ///
    /// In the deque:
    ///   - The owner only calls this after decrementing `bottom` and
    ///     confirming `bottom >= top` (meaning the slot is live).
    ///   - A thief only calls this after observing `top < bottom` with an
    ///     Acquire load of `bottom` (which pairs with the Release store in
    ///     `push`, ensuring the write is visible) and before its CAS on
    ///     `top` succeeds (so at most one thief reads each slot).
    unsafe fn read(&self, index: isize) -> T {
        let slot = self.slot(index);
        (*slot).assume_init_read()
    }

    /// Return a raw pointer to the `UnsafeCell` contents at `index % cap`.
    fn slot(&self, index: isize) -> *mut MaybeUninit<T> {
        // Wrapping modulo by a power-of-two mask.  Cast to usize first to
        // avoid a negative index after the mask (isize negatives become large
        // usize values, but the mask keeps them in-bounds).
        let i = (index as usize) & (self.cap - 1);
        self.slots[i].get()
    }
}

/// A work-stealing deque.
///
/// - The **owner** thread pushes and pops from the **bottom** (LIFO).
/// - **Thieves** (other threads) steal from the **top** (FIFO).
///
/// This decoupling means the owner gets cache-local tasks (recently
/// pushed = recently touched data), while thieves get older, larger
/// tasks (better for amortizing steal overhead).
///
/// # Implementation Choice
///
/// You may implement this as:
///   - **Two-Lock Deque**: simpler, uses Mutex for top and bottom.
///   - **Chase–Lev Deque**: lock-free owner path, CAS-based steal. (Bonus)
///
/// Document your choice in the writeup.
pub struct WorkStealingDeque<T> {
    top: AtomicIsize,
    bottom: AtomicIsize,
    buffer: AtomicPtr<CircularBuffer<T>>,
}

impl<T: Send> WorkStealingDeque<T> {
    /// Create a new empty deque.
    pub fn new() -> Self {
        // TODO: Implement new.
        todo!("Implement WorkStealingDeque::new")
    }

    /// Push an item to the bottom of the deque.
    ///
    /// Called only by the **owner** thread.
    pub fn push(&self, item: T) {
        // TODO: Implement push.
        //
        // For the single-lock version:
        //   Lock the mutex, push_back(item).
        //
        // For Chase–Lev:
        //   Write item at buffer[bottom], increment bottom.
        //   Grow buffer if needed.
        todo!("Implement WorkStealingDeque::push")
    }

    /// Pop an item from the bottom of the deque (LIFO).
    ///
    /// Called only by the **owner** thread.
    /// Returns `None` if the deque is empty.
    pub fn pop(&self) -> Option<T> {
        // TODO: Implement pop.
        //
        // For the single-lock version:
        //   Lock the mutex, pop_back().
        //
        // For Chase–Lev:
        //   Decrement bottom. If bottom > top, return item.
        //   If bottom == top, CAS top to top+1. If success, return item.
        //   Otherwise, reset bottom = top + 1, return None.
        todo!("Implement WorkStealingDeque::pop")
    }

    /// Steal an item from the top of the deque (FIFO).
    ///
    /// Called by **thief** threads (any thread other than the owner).
    /// Returns `StealResult::Success(item)` if an item was stolen,
    /// `StealResult::Empty` if the deque is empty, or
    /// `StealResult::Conflict` if another thief won the race.
    pub fn steal(&self) -> StealResult<T> {
        // TODO: Implement steal.
        //
        // For the single-lock version:
        //   Try to lock the mutex (try_lock).
        //   - If lock acquired: pop_front(). Return Success or Empty.
        //   - If lock not acquired: return Conflict.
        //
        // For Chase–Lev:
        //   Read top. If top >= bottom, return Empty.
        //   Read item at buffer[top].
        //   CAS top from old to old+1.
        //   If CAS succeeds, return Success(item).
        //   Otherwise, return Conflict.
        todo!("Implement WorkStealingDeque::steal")
    }

    /// Returns the current number of items (approximate, for metrics).
    pub fn len(&self) -> usize {
        self.inner.lock().unwrap().len()
    }

    /// Returns true if the deque appears empty.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use std::thread;

    #[test]
    fn test_push_pop_lifo() {
        let d = WorkStealingDeque::new();
        d.push(1);
        d.push(2);
        d.push(3);
        assert_eq!(d.pop(), Some(3)); // LIFO
        assert_eq!(d.pop(), Some(2));
        assert_eq!(d.pop(), Some(1));
        assert_eq!(d.pop(), None);
    }

    #[test]
    fn test_steal_fifo() {
        let d = WorkStealingDeque::new();
        d.push(1);
        d.push(2);
        d.push(3);
        assert_eq!(d.steal(), StealResult::Success(1)); // FIFO
        assert_eq!(d.steal(), StealResult::Success(2));
        assert_eq!(d.steal(), StealResult::Success(3));
        assert_eq!(d.steal(), StealResult::Empty);
    }

    #[test]
    fn test_push_pop_interleaved() {
        let d = WorkStealingDeque::new();
        d.push(1);
        d.push(2);
        assert_eq!(d.pop(), Some(2));
        d.push(3);
        assert_eq!(d.pop(), Some(3));
        assert_eq!(d.pop(), Some(1));
    }

    #[test]
    fn test_steal_empty() {
        let d = WorkStealingDeque::<i32>::new();
        assert_eq!(d.steal(), StealResult::Empty);
    }

    #[test]
    fn test_concurrent_steal() {
        let d = Arc::new(WorkStealingDeque::new());
        let n = 1000;

        // Owner pushes N items.
        for i in 0..n {
            d.push(i);
        }

        // 4 thieves steal concurrently.
        let mut handles = vec![];
        for _ in 0..4 {
            let d = Arc::clone(&d);
            handles.push(thread::spawn(move || {
                let mut stolen = vec![];
                loop {
                    match d.steal() {
                        StealResult::Success(v) => stolen.push(v),
                        StealResult::Empty => break,
                        StealResult::Conflict => continue,
                    }
                }
                stolen
            }));
        }

        let mut all: Vec<i32> = handles
            .into_iter()
            .flat_map(|h| h.join().unwrap())
            .collect();
        all.sort();

        assert_eq!(all.len(), n as usize);
        for (i, v) in all.iter().enumerate() {
            assert_eq!(*v, i as i32);
        }
    }

    #[test]
    fn test_owner_and_thieves() {
        let d = Arc::new(WorkStealingDeque::new());
        let n = 500;

        for i in 0..n {
            d.push(i);
        }

        // Owner pops from bottom, thief steals from top, concurrently.
        let d2 = Arc::clone(&d);
        let thief = thread::spawn(move || {
            let mut stolen = vec![];
            loop {
                match d2.steal() {
                    StealResult::Success(v) => stolen.push(v),
                    StealResult::Empty => break,
                    StealResult::Conflict => {}
                }
            }
            stolen
        });

        let mut popped = vec![];
        loop {
            match d.pop() {
                Some(v) => popped.push(v),
                None => break,
            }
        }

        let stolen = thief.join().unwrap();
        let mut all: Vec<i32> = popped.into_iter().chain(stolen).collect();
        all.sort();

        // Every item should appear exactly once.
        assert_eq!(all.len(), n as usize);
        for (i, v) in all.iter().enumerate() {
            assert_eq!(*v, i as i32);
        }
    }
}
