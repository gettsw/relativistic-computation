//! Discrete-event loop (core/transport.Sim): simulated ms, ties run in scheduling order.
use std::cmp::Ordering;
use std::collections::BinaryHeap;

struct Item<A>(f64, u64, A);

impl<A> PartialEq for Item<A> {
    fn eq(&self, o: &Self) -> bool {
        self.cmp(o) == Ordering::Equal
    }
}
impl<A> Eq for Item<A> {}
impl<A> PartialOrd for Item<A> {
    fn partial_cmp(&self, o: &Self) -> Option<Ordering> {
        Some(self.cmp(o))
    }
}
impl<A> Ord for Item<A> {
    // reversed: BinaryHeap is a max-heap, we want the earliest (t, n) on top
    fn cmp(&self, o: &Self) -> Ordering {
        o.0.total_cmp(&self.0).then(o.1.cmp(&self.1))
    }
}

pub struct Sim<A> {
    pub t: f64,
    q: BinaryHeap<Item<A>>,
    n: u64,
}

impl<A> Default for Sim<A> {
    fn default() -> Self {
        Sim { t: 0.0, q: BinaryHeap::new(), n: 0 }
    }
}

impl<A> Sim<A> {
    pub fn at(&mut self, dt: f64, a: A) {
        self.q.push(Item(self.t + dt, self.n, a));
        self.n += 1;
    }

    /// Time of the earliest queued action.
    pub fn peek(&self) -> Option<f64> {
        self.q.peek().map(|it| it.0)
    }

    /// Next action due at or before `until`, advancing the clock to it; None when there is none.
    pub fn next(&mut self, until: f64) -> Option<A> {
        if self.q.peek()?.0 > until {
            return None;
        }
        let Item(t, _, a) = self.q.pop()?;
        self.t = t;
        Some(a)
    }
}
