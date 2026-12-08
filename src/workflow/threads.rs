//! The dbt threads of a run.
//!
//! dbt numbers the slots its nodes run in and names them `Thread-1`, `Thread-2`
//! and so on. The run's slots are its outstanding activities, so the workflow
//! hands the numbers out: a node then keeps its thread across retries and
//! across workers, and no two nodes in flight share one.

use std::collections::BTreeSet;

/// Hands out the lowest thread number not in use, as dbt does.
///
/// Deterministic: what it returns depends only on the order of calls.
#[derive(Debug, Default)]
pub(super) struct ThreadPool {
    in_use: BTreeSet<usize>,
}

impl ThreadPool {
    pub(super) fn acquire(&mut self) -> usize {
        let lowest_free = (1..)
            .zip(&self.in_use)
            .find_map(|(number, used)| (number != *used).then_some(number))
            .unwrap_or(self.in_use.len() + 1);
        self.in_use.insert(lowest_free);
        lowest_free
    }

    pub(super) fn release(&mut self, thread: usize) {
        self.in_use.remove(&thread);
    }
}

/// The name dbt gives a thread.
pub(super) fn thread_name(thread: usize) -> String {
    format!("Thread-{thread}")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_lowest_free_thread_is_handed_out() {
        let mut pool = ThreadPool::default();
        assert_eq!([pool.acquire(), pool.acquire(), pool.acquire()], [1, 2, 3]);
        pool.release(2);
        pool.release(1);
        assert_eq!([pool.acquire(), pool.acquire(), pool.acquire()], [1, 2, 4]);
    }

    #[test]
    fn threads_are_named_as_dbt_names_them() {
        assert_eq!(thread_name(3), "Thread-3");
    }
}
