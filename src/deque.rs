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
        let slots: Box<[UnsafeCell<MaybeUninit<T>>]> = (0..cap)
            .map(|_| UnsafeCell::new(MaybeUninit::uninit()))
            .collect::<Vec<_>>()
            .into_boxed_slice();
        Self { cap, slots }
    }

    /// Write `val` into slot `index % cap`
    ///
    /// # Safety
    /// The caller must guarantee that no other thread is concurrently
    /// reading or writing this same slot.  In the deque this is upheld
    unsafe fn write(&self, index: isize, val: T) {
        let slot = self.slot(index);
        unsafe { (*slot).write(val); }
    }

    /// Read (and move out) the value at slot `index % cap`.
    ///
    /// # Safety
    /// The caller must guarantee:
    ///   1. The slot was previously initialized by a `write`.
    ///   2. No other thread will read or write the same slot concurrently.
    unsafe fn read(&self, index: isize) -> T {
        let slot = self.slot(index);
        unsafe { (*slot).assume_init_read() }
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

// SAFETY: `CircularBuffer` contains `UnsafeCell`, which is not `Sync` by
// default.  We assert `Sync` here because the deque's invariants ensure that 
// concurrent accesses to the same slot never overlap without synchronization.
unsafe impl<T: Send> Sync for CircularBuffer<T> {}

/// A work-stealing deque.
///
/// - The **owner** thread pushes and pops from the **bottom** (LIFO).
/// - **Thieves** (other threads) steal from the **top** (FIFO).
///
/// This decoupling means the owner gets cache-local tasks (recently
/// pushed = recently touched data), while thieves get older, larger
/// tasks (better for amortizing steal overhead).
pub struct WorkStealingDeque<T> {
    /// Next free slot on the owner's end.  Written only by the owner.
    top: AtomicIsize,
    /// Oldest live slot. Updated by thieves by CAS, read by the owner
    /// in `pop` to detect the last-element race.
    bottom: AtomicIsize,
    /// Pointer to the circular buffer.  `AtomicPtr` lets us read it from
    /// any thread without a lock.  For fixed capacity this never changes
    /// after construction.
    buffer: AtomicPtr<CircularBuffer<T>>,
}

impl<T: Send> WorkStealingDeque<T> {
    /// Default capacity: 1024 slots.
    const DEFAULT_CAP: usize = 1024;

    /// Create a new empty deque.
    pub fn new() -> Self {
        let buf = Box::into_raw(Box::new(CircularBuffer::new(Self::DEFAULT_CAP)));
        Self {
            bottom: AtomicIsize::new(0),
            top: AtomicIsize::new(0),
            buffer: AtomicPtr::new(buf),
        }
    }

    /// Push an item to the bottom of the deque.
    ///
    /// Called only by the **owner** thread.
    pub fn push(&self, item: T) {
        let b = self.bottom.load(Ordering::Relaxed);
        let t = self.top.load(Ordering::Acquire);

        // SAFETY: `buffer` is initialized in `new` and never freed while
        // the deque is alive (we drop it in the `Drop` impl).
        let buf = unsafe { &*self.buffer.load(Ordering::Relaxed) };

        assert!(
            (b.wrapping_sub(t) as usize) < buf.cap,
            "WorkStealingDeque exceeded capacity ({}); increase DEFAULT_CAP",
            buf.cap
        );

        // SAFETY: We hold exclusive ownership of slot `b`:
        //   - `b` is past every slot a thief could claim (`top <= b - 1`).
        //   - No other writer exists (`push` is owner-only).
        // The Release store of `bottom` below makes this write visible to
        // any thief that subsequently loads `bottom` with Acquire.
        unsafe { buf.write(b, item) };

        // Release: pairs with the Acquire load of `bottom` in `steal`,
        // ensuring the slot write above is visible before the thief reads it.
        self.bottom.store(b + 1, Ordering::Release);

    }

    /// Pop an item from the bottom of the deque (LIFO).
    ///
    /// Called only by the **owner** thread.
    /// Returns `None` if the deque is empty.
    pub fn pop(&self) -> Option<T> {
        // Tentatively claim the bottom slot by decrementing first.
        let b = self.bottom.load(Ordering::Relaxed) - 1;

        // SeqCst: must be totally ordered with the SeqCst load of `top`
        // below.  Together they form a sequentially consistent view of
        // both indices, which is required to correctly resolve the race
        // where the owner and a thief both try to take the last element.
        self.bottom.store(b, Ordering::SeqCst);

        let t = self.top.load(Ordering::SeqCst);

        if t > b {
            // Buffer was already empty before we decremented.
            // Restore bottom to its correct empty state.
            self.bottom.store(t, Ordering::Relaxed);
            return None;
        }

        // SAFETY: Slot `b` is live (`t <= b`) and we have tentative
        // ownership because we decremented `bottom`.
        let buf = unsafe { &*self.buffer.load(Ordering::Relaxed) };
        let item = unsafe { buf.read(b) };

        if t == b {
            // We are racing a thief for the *last* element (slot `b == t`).
            // Use a CAS on `top` to decide the winner.
            //
            // AcqRel: the Acquire side pairs with the Release in a
            // concurrent thief's CAS; the Release side makes our increment
            // visible to the next operation on `top`.
            let won = self
                .top
                .compare_exchange(t, t + 1, Ordering::SeqCst, Ordering::Relaxed)
                .is_ok();

            // Whether we won or lost, the buffer is now empty:
            // set bottom = top + 1.
            self.bottom.store(t + 1, Ordering::Relaxed);

            if won {
                Some(item)
            } else {
                // The thief took it; `item` was moved out of the slot above
                // so we must not drop it here — forget it and return None.
                std::mem::forget(item);
                None
            }
        } else {
            // More than one element remained; no race possible.
            Some(item)
        }
    }

    /// Steal an item from the top of the deque (FIFO).
    ///
    /// Called by **thief** threads (any thread other than the owner).
    /// Returns `StealResult::Success(item)` if an item was stolen,
    /// `StealResult::Empty` if the deque is empty, or
    /// `StealResult::Conflict` if another thief won the race.
    pub fn steal(&self) -> StealResult<T> {
        // Acquire: pairs with the Release store of `bottom` in `push`,
        // ensuring that if we observe `t < b`, the slot at `t` is
        // initialized and its write is visible to us.
        let t = self.top.load(Ordering::Acquire);
        let b = self.bottom.load(Ordering::Acquire);

        if t >= b {
            return StealResult::Empty;
        }

        // SAFETY: Slot `t` is live (`t < b`).  We read *before* the CAS
        // so that we don't hold a reference across the CAS (another thief
        // could win and immediately write the slot via a future push).
        // Reading before the CAS is safe because:
        //   - The slot was written by `push` before the Release store of
        //     `bottom`, so our Acquire load of `bottom` above makes it
        //     visible.
        //   - If our CAS fails, we return `Conflict` and must not use
        //     the value — we call `forget` to avoid dropping
        //     unowned memory.
        let buf = unsafe { &*self.buffer.load(Ordering::Relaxed) };
        let item = unsafe { buf.read(t) };

        // Try to advance `top` from `t` to `t + 1`.
        // SeqCst: needed to totally order steals with the owner's SeqCst
        // pop so that both sides agree on who took the last element.
        match self.top.compare_exchange(t, t + 1, Ordering::SeqCst, Ordering::Relaxed) {
            Ok(_) => StealResult::Success(item),
            Err(_) => {
                // Lost the race to another thief (or the owner's pop).
                // We moved `item` out of the slot but don't own it.
                std::mem::forget(item);
                StealResult::Conflict
            }
        }
    }

    /// Returns the current number of items (approximate, for metrics).
    pub fn len(&self) -> usize {
        let b = self.bottom.load(Ordering::Relaxed);
        let t = self.top.load(Ordering::Relaxed);
        b.saturating_sub(t) as usize
    }

    /// Returns true if the deque appears empty.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

impl<T> Drop for WorkStealingDeque<T> {
    fn drop(&mut self) {
        // Reclaim the buffer allocation.
        //
        // SAFETY: `buffer` was created with `Box::into_raw` in `new` and
        // is never freed elsewhere.  By the time `drop` runs, no other
        // thread holds a reference to this deque (it is being dropped),
        // so no concurrent access is possible.
        //
        // We also need to drop any remaining live items in [top, bottom).
        // The indices are loaded Relaxed because we have exclusive access.
        let buf_ptr = self.buffer.load(Ordering::Relaxed);
        let buf = unsafe { &*buf_ptr };
        let b = *self.bottom.get_mut();
        let t = *self.top.get_mut();
        for i in t..b {
            // SAFETY: slots in [t, b) are initialized (pushed, not yet
            // popped or stolen).
            unsafe { buf.read(i) }; // moves out, which drops the T
        }
        // SAFETY: same as above — sole owner, created via Box::into_raw.
        unsafe { drop(Box::from_raw(buf_ptr)) };
    }
}

// SAFETY: `WorkStealingDeque<T>` is safe to send across threads because:
//   - `AtomicIsize` and `AtomicPtr` are themselves `Send + Sync`.
//   - The underlying `CircularBuffer<T>` is `Sync` (we asserted this above)
//     and is `Send` when `T: Send`.
//   - All concurrent accesses to the buffer go through the unsafe blocks
//     documented above, which enforce the required exclusion invariants.
unsafe impl<T: Send> Send for WorkStealingDeque<T> {}
unsafe impl<T: Send> Sync for WorkStealingDeque<T> {}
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
