use crate::frame::Reason;
use crate::proto::{WindowSize, MAX_WINDOW_SIZE};
use crate::tracing;

use std::fmt;

// We don't want to send WINDOW_UPDATE frames for tiny changes, but instead
// aggregate them when the changes are significant. Many implementations do
// this by keeping a "ratio" of the update version the allowed window size.
//
// While some may wish to represent this ratio as percentage, using a f32,
// we skip having to deal with float math and stick to integers. To do so,
// the "ratio" is represented by 2 i32s, split into the numerator and
// denominator. For example, a 50% ratio is simply represented as 1/2.
//
// An example applying this ratio: If a stream has an allowed window size of
// 100 bytes, WINDOW_UPDATE frames are scheduled when the unclaimed change
// becomes greater than 1/2, or 50 bytes.
const UNCLAIMED_NUMERATOR: i32 = 1;
const UNCLAIMED_DENOMINATOR: i32 = 2;

#[test]
#[allow(clippy::assertions_on_constants)]
fn sanity_unclaimed_ratio() {
    assert!(UNCLAIMED_NUMERATOR < UNCLAIMED_DENOMINATOR);
    assert!(UNCLAIMED_NUMERATOR >= 0);
    assert!(UNCLAIMED_DENOMINATOR > 0);
}

#[derive(Copy, Clone, Debug)]
pub struct FlowControl {
    /// Window the peer knows about.
    ///
    /// This can go negative if a SETTINGS_INITIAL_WINDOW_SIZE is received.
    ///
    /// For example, say the peer sends a request and uses 32kb of the window.
    /// We send a SETTINGS_INITIAL_WINDOW_SIZE of 16kb. The peer has to adjust
    /// its understanding of the capacity of the window, and that would be:
    ///
    /// ```notrust
    /// default (64kb) - used (32kb) - settings_diff (64kb - 16kb): -16kb
    /// ```
    window_size: Window,

    /// Window that we know about.
    ///
    /// This can go negative if a user declares a smaller target window than
    /// the peer knows about.
    available: Window,

    /// FAIM (#1985): how much more both of them would hold if they could pass the largest
    /// window there is. See `count`.
    uncounted: WindowSize,
}

impl FlowControl {
    pub fn new() -> FlowControl {
        FlowControl {
            window_size: Window(0),
            available: Window(0),
            uncounted: 0,
        }
    }

    /// Returns the window size as known by the peer
    pub fn window_size(&self) -> WindowSize {
        self.window_size.as_size()
    }

    /// Returns the window size available to the consumer
    pub fn available(&self) -> Window {
        self.available
    }

    /// Returns true if there is unavailable window capacity
    pub fn has_unavailable(&self) -> bool {
        if self.window_size < 0 {
            return false;
        }

        self.window_size > self.available
    }

    pub fn claim_capacity(&mut self, capacity: WindowSize) -> Result<(), Reason> {
        self.available.decrease_by(capacity)
    }

    pub fn assign_capacity(&mut self, capacity: WindowSize) -> Result<(), Reason> {
        self.available.increase_by(capacity)
    }

    /// FAIM (#490): grows the window the peer may send into, and the capacity this side
    /// may announce, both by `sz`, without a WINDOW_UPDATE to announce it: the peer has
    /// been told by other means. Neither grows when the peer's window would pass the
    /// largest there is, `beyond` and `in_flight` as `peers_window_fits` takes them.
    pub fn grow_window(
        &mut self,
        sz: WindowSize,
        beyond: i64,
        in_flight: WindowSize,
    ) -> Result<(), Reason> {
        if !self.peers_window_fits(beyond - i64::from(sz), in_flight) {
            return Err(Reason::FLOW_CONTROL_ERROR);
        }
        self.count(sz, in_flight);
        Ok(())
    }

    /// FAIM (#1985): whether the window of a peer that is `beyond` below the one counted
    /// here is no larger than RFC 9113 §6.9.1 allows, once it is told of everything it sent
    /// that this side has or hasn't released, `in_flight` of it not yet.
    pub fn peers_window_fits(&self, beyond: i64, in_flight: WindowSize) -> bool {
        let counted = i64::from(self.window_size.0.max(self.available.0));
        let peers = counted + i64::from(self.uncounted) + i64::from(in_flight) - beyond;
        peers <= i64::from(MAX_WINDOW_SIZE)
    }

    /// FAIM (#1985): counts `sz` more of a window than before, in both, as far as they go
    /// with room left for the `in_flight` bytes still to be released, and keeps the rest in
    /// mind.
    ///
    /// This side goes on counting a window its peer was told is smaller, so the two of them
    /// can pass the largest there is while the peer's own doesn't. What is counted here is
    /// then as much as the peer can have at least.
    pub fn count(&mut self, sz: WindowSize, in_flight: WindowSize) {
        let more = self.uncounted.saturating_add(sz);
        let counted = i64::from(self.window_size.0.max(self.available.0));
        let room = i64::from(MAX_WINDOW_SIZE) - counted - i64::from(in_flight);
        let counts = i64::from(more).min(room.max(0));
        // It fits: no more than the room left below the largest.
        self.window_size.0 += counts as i32;
        self.available.0 += counts as i32;
        self.uncounted = more - counts as WindowSize;
    }

    /// If a WINDOW_UPDATE frame should be sent, returns a positive number
    /// representing the increment to be used.
    ///
    /// If there is no available bytes to be reclaimed, or the number of
    /// available bytes does not reach the threshold, this returns `None`.
    ///
    /// This represents pending outbound WINDOW_UPDATE frames.
    pub fn unclaimed_capacity(&self) -> Option<WindowSize> {
        self.unclaimed_capacity_beyond(0)
    }

    /// FAIM (#1985): `unclaimed_capacity`, for a peer whose window is `beyond` below the one
    /// counted here: it was told of a smaller one that this side doesn't hold it to. What is
    /// unclaimed is significant once it is to the peer, which stops at the end of its own, or
    /// here, as this side may count less until the peer acknowledges a larger window.
    pub fn unclaimed_capacity_beyond(&self, beyond: i64) -> Option<WindowSize> {
        let available = self.available;

        if self.window_size >= available {
            return None;
        }

        let unclaimed = available.0 - self.window_size.0;
        let peers = i64::from(self.window_size.0) + i64::from(self.uncounted) - beyond;
        let least = peers.min(i64::from(self.window_size.0));
        let threshold = least / i64::from(UNCLAIMED_DENOMINATOR) * i64::from(UNCLAIMED_NUMERATOR);

        if i64::from(unclaimed) < threshold {
            None
        } else {
            Some(unclaimed as WindowSize)
        }
    }

    /// Increase the window size.
    ///
    /// This is called after receiving a WINDOW_UPDATE frame
    pub fn inc_window(&mut self, sz: WindowSize) -> Result<(), Reason> {
        let (val, overflow) = self.window_size.0.overflowing_add(sz as i32);

        if overflow {
            return Err(Reason::FLOW_CONTROL_ERROR);
        }

        if val > MAX_WINDOW_SIZE as i32 {
            return Err(Reason::FLOW_CONTROL_ERROR);
        }

        tracing::trace!(
            "inc_window; sz={}; old={}; new={}",
            sz,
            self.window_size,
            val
        );

        self.window_size = Window(val);
        Ok(())
    }

    /// Decrement the send-side window size.
    ///
    /// This is called after receiving a SETTINGS frame with a lower
    /// INITIAL_WINDOW_SIZE value.
    pub fn dec_send_window(&mut self, sz: WindowSize) -> Result<(), Reason> {
        tracing::trace!(
            "dec_window; sz={}; window={}, available={}",
            sz,
            self.window_size,
            self.available
        );
        // ~~This should not be able to overflow `window_size` from the bottom.~~ wrong. it can.
        self.window_size.decrease_by(sz)?;
        Ok(())
    }

    /// Decrement the recv-side window size.
    ///
    /// This is called after receiving a SETTINGS ACK frame with a lower
    /// INITIAL_WINDOW_SIZE value.
    pub fn dec_recv_window(&mut self, sz: WindowSize) -> Result<(), Reason> {
        tracing::trace!(
            "dec_recv_window; sz={}; window={}, available={}",
            sz,
            self.window_size,
            self.available
        );
        // FAIM (#1985): what wasn't counted goes first.
        let uncounted = sz.min(self.uncounted);
        self.uncounted -= uncounted;
        let sz = sz - uncounted;
        // This should not be able to overflow `window_size` from the bottom.
        self.window_size.decrease_by(sz)?;
        self.available.decrease_by(sz)?;
        Ok(())
    }

    /// Decrements the window reflecting data has actually been sent. The caller
    /// must ensure that the window has capacity.
    pub fn send_data(&mut self, sz: WindowSize) -> Result<(), Reason> {
        tracing::trace!(
            "send_data; sz={}; window={}; available={}",
            sz,
            self.window_size,
            self.available
        );

        // If send size is zero it's meaningless to update flow control window
        if sz > 0 {
            // Ensure that the argument is correct
            assert!(self.window_size.0 >= sz as i32);

            // Update values
            self.window_size.decrease_by(sz)?;
            self.available.decrease_by(sz)?;
        }
        Ok(())
    }
}

/// The current capacity of a flow-controlled Window.
///
/// This number can go negative when either side has used a certain amount
/// of capacity when the other side advertises a reduction in size.
///
/// This type tries to centralize the knowledge of addition and subtraction
/// to this capacity, instead of having integer casts throughout the source.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd)]
pub struct Window(i32);

impl Window {
    pub fn as_size(&self) -> WindowSize {
        if self.0 < 0 {
            0
        } else {
            self.0 as WindowSize
        }
    }

    pub fn checked_size(&self) -> WindowSize {
        assert!(self.0 >= 0, "negative Window");
        self.0 as WindowSize
    }

    pub fn decrease_by(&mut self, other: WindowSize) -> Result<(), Reason> {
        if let Some(v) = self.0.checked_sub(other as i32) {
            self.0 = v;
            Ok(())
        } else {
            Err(Reason::FLOW_CONTROL_ERROR)
        }
    }

    pub fn increase_by(&mut self, other: WindowSize) -> Result<(), Reason> {
        let other = self.add(other)?;
        self.0 = other.0;
        Ok(())
    }

    pub fn add(&self, other: WindowSize) -> Result<Self, Reason> {
        if let Some(v) = self.0.checked_add(other as i32) {
            Ok(Self(v))
        } else {
            Err(Reason::FLOW_CONTROL_ERROR)
        }
    }
}

impl PartialEq<usize> for Window {
    fn eq(&self, other: &usize) -> bool {
        if self.0 < 0 {
            false
        } else {
            (self.0 as usize).eq(other)
        }
    }
}

impl PartialOrd<usize> for Window {
    fn partial_cmp(&self, other: &usize) -> Option<::std::cmp::Ordering> {
        if self.0 < 0 {
            Some(::std::cmp::Ordering::Less)
        } else {
            (self.0 as usize).partial_cmp(other)
        }
    }
}

impl fmt::Display for Window {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        fmt::Display::fmt(&self.0, f)
    }
}

impl From<Window> for isize {
    fn from(w: Window) -> isize {
        w.0 as isize
    }
}

/// FAIM (#1985): one stream's window against the peer's own, as RFC 9113 §6.9 has it.
#[cfg(test)]
mod told_windows {
    use super::*;

    const MAX: i64 = MAX_WINDOW_SIZE as i64;

    struct Chance(u64);

    impl Chance {
        fn below(&mut self, n: i64) -> i64 {
            self.0 ^= self.0 << 13;
            self.0 ^= self.0 >> 7;
            self.0 ^= self.0 << 17;
            (self.0 % n as u64) as i64
        }

        /// A window, a grant or a length of any size, the largest and none among them.
        fn size(&mut self) -> i64 {
            match self.below(8) {
                0 => 0,
                1 => MAX,
                2 => MAX - self.below(100_000),
                3 => 65_535,
                4 => self.below(MAX + 1),
                5 => 1 << 30,
                _ => self.below(1_000_000),
            }
        }
    }

    /// What `Recv` keeps, and the peer's window, counted apart from it.
    struct Model {
        flow: FlowControl,
        /// The initial window counted here, and the peer's.
        init: i64,
        peers_init: i64,
        peers: i64,
        in_flight: i64,
        unclaimed: i64,
        was_told: bool,
    }

    impl Model {
        fn new(first: i64) -> Self {
            let mut flow = FlowControl::new();
            flow.inc_window(65_535).unwrap();
            flow.assign_capacity(65_535).unwrap();
            Model {
                flow,
                init: 65_535,
                peers_init: first,
                peers: first,
                in_flight: 0,
                unclaimed: 0,
                was_told: false,
            }
        }

        fn beyond(&self) -> i64 {
            self.init - self.peers_init
        }

        /// The smaller of the peer's window and what this side takes of it.
        fn least(&self) -> i64 {
            self.peers.min(i64::from(self.flow.window_size.0))
        }

        /// Whether the peer's window may grow by `sz`: with what it is still owed, too.
        fn may_grow(&self, sz: i64) -> bool {
            self.peers + self.unclaimed + self.in_flight + sz <= MAX
        }

        fn is_exact(&self) {
            let counted = i64::from(self.flow.window_size.0);
            let uncounted = i64::from(self.flow.uncounted);
            assert_eq!(counted + uncounted - self.beyond(), self.peers);
            assert_eq!(i64::from(self.flow.available.0) - counted, self.unclaimed);
        }

        /// The peer's acknowledgment of this side's first SETTINGS, which named `first`.
        fn acknowledged(&mut self, first: i64) {
            if self.was_told {
                let init = self.init.max(first);
                let inc = (init - self.init) as WindowSize;
                self.flow.count(inc, self.in_flight as WindowSize);
                self.init = init;
            } else if first < self.init {
                let dec = (self.init - first) as WindowSize;
                self.flow.dec_recv_window(dec).unwrap();
                self.init = first;
            } else {
                let inc = (first - self.init) as WindowSize;
                self.flow.inc_window(inc).unwrap();
                self.flow.assign_capacity(inc).unwrap();
                self.init = first;
            }
        }

        fn told(&mut self, target: i64) {
            let may = self.may_grow(target - self.peers_init);
            let in_flight = self.in_flight as WindowSize;
            let beyond = self.init - target;
            assert_eq!(self.flow.peers_window_fits(beyond, in_flight), may);
            if may {
                let init = self.init.max(target);
                self.flow.count((init - self.init) as WindowSize, in_flight);
                self.init = init;
                self.peers += target - self.peers_init;
                self.peers_init = target;
                self.was_told = true;
            }
        }

        fn granted(&mut self, sz: i64) {
            let may = self.may_grow(sz);
            let before = self.flow;
            let (beyond, in_flight) = (self.beyond(), self.in_flight as WindowSize);
            let grew = self.flow.grow_window(sz as WindowSize, beyond, in_flight);
            assert_eq!(grew.is_ok(), may, "{:?} by {}", before, sz);
            if may {
                self.peers += sz;
            }
        }

        fn received(&mut self, sz: i64, acknowledged: bool) {
            // Until it acknowledges, a peer that was given more sends no more than 65,535.
            let counted = i64::from(self.flow.window_size.0);
            assert!(!acknowledged && !self.was_told || counted >= self.peers);
            let sz = sz.min(self.peers).min(counted).max(0);
            self.flow.send_data(sz as WindowSize).unwrap();
            self.peers -= sz;
            self.in_flight += sz;
        }

        fn released(&mut self, sz: i64, announced: bool) {
            let sz = sz.min(self.in_flight);
            self.in_flight -= sz;
            if announced {
                self.flow.assign_capacity(sz as WindowSize).unwrap();
                self.unclaimed += sz;
            }
        }

        fn announces(&mut self) {
            let due = self.flow.unclaimed_capacity_beyond(self.beyond());
            if let Some(sz) = due {
                assert_eq!(i64::from(sz), self.unclaimed);
                assert!(self.unclaimed >= self.least() / 2, "not worth it yet");
                self.flow.inc_window(sz).unwrap();
                self.peers += self.unclaimed;
                self.unclaimed = 0;
            }
            // Never so much that the peer runs out with some of it kept back.
            assert!(self.unclaimed == 0 || self.unclaimed < self.least() / 2);
        }
    }

    /// A window counted here is the peer's to the byte, however large the two get: no grant
    /// the peer may have is refused, and every one it may not.
    #[test]
    fn a_peers_window_is_counted_exactly_whatever_it_is_told() {
        for seed in 1..=20_000_u64 {
            let mut chance = Chance(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1);
            let first = chance.size();
            let mut model = Model::new(first);
            let mut acknowledged = false;
            for _ in 0..60 {
                let sz = chance.size();
                match chance.below(9) {
                    0 => model.told(sz),
                    1 => model.granted(sz),
                    // Up to the largest, exactly, and a byte past it.
                    2 => {
                        let room = MAX - model.peers - model.unclaimed - model.in_flight;
                        let past = room + chance.below(2);
                        if past <= MAX {
                            model.granted(past.max(0));
                        }
                    }
                    3 | 4 => model.received(sz, acknowledged),
                    5 => model.released(sz, true),
                    6 => model.released(sz, false),
                    7 if !acknowledged => {
                        model.acknowledged(first);
                        acknowledged = true;
                    }
                    _ => model.announces(),
                }
                model.is_exact();
            }
        }
    }
}
