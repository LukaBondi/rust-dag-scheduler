use std::collections::VecDeque;
use std::sync::Mutex;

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
    // TODO: Choose your internal representation.
    //
    // Option 1 (Two-Lock):
    //   inner: Mutex<VecDeque<T>>,
    //
    //   This is simpler but all operations contend on one lock.
    //   A slightly better variant uses two Mutexes (one for the owner
    //   end, one for the thief end) but requires care when the deque
    //   has 0 or 1 elements.
    //
    // Option 2 (Chase–Lev):
    //   top: AtomicIsize,
    //   bottom: AtomicIsize,
    //   buffer: AtomicPtr<CircularBuffer<T>>,
    //
    //   Lock-free on the owner path. More complex.
    //
    // For the starter code, we provide the single-lock skeleton.
    // You are free to change this entirely.
    inner: Mutex<VecDeque<T>>,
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
