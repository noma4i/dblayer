use std::sync::Weak;

use super::gate::EpochGate;
use super::sync::{lock, Arc, AtomicBool, Mutex, Ordering};

/// `None` is vacant. A holder is the gate of its database, empty until `bind`: the slot keeps no closing state of its own.
type Holder = Arc<Mutex<Option<Weak<EpochGate>>>>;

#[derive(Clone)]
pub struct OpenSlot(Holder);

pub struct OpenLease {
    slot: Holder,
    released: AtomicBool,
}

/// Why a slot refuses a reservation.
pub(crate) enum Occupied {
    Held,
    Closing,
}

impl OpenSlot {
    pub fn new() -> Self { Self(Arc::new(Mutex::new(None))) }

    pub fn acquire(&self) -> Option<OpenLease> { self.admit().ok() }

    /// `Closing` once the gate of the holder is shut.
    pub(crate) fn admit(&self) -> Result<OpenLease, Occupied> {
        let mut slot = lock(&self.0);
        let Some(holder) = &*slot else {
            *slot = Some(Weak::new());
            return Ok(OpenLease { slot: self.0.clone(), released: AtomicBool::new(false) });
        };
        // The holder and its gate are read in one cut: no release falls between them. `shutdown` never takes the slot lock.
        let gate = holder.upgrade();
        let shut = gate.as_ref().is_some_and(|gate| gate.is_shut());
        drop(slot);
        // After the slot lock: this may be the last reference to the gate.
        drop(gate);
        Err(if shut { Occupied::Closing } else { Occupied::Held })
    }
}

impl Default for OpenSlot {
    fn default() -> Self { Self::new() }
}

impl OpenLease {
    /// Admission reads the shutdown of `gate` from now on. A gate shut before this call counts. A released lease binds nothing.
    pub(crate) fn bind(&self, gate: &std::sync::Arc<EpochGate>) {
        let mut slot = lock(&self.slot);
        if !self.released.load(Ordering::SeqCst) { *slot = Some(std::sync::Arc::downgrade(gate)); }
    }

    /// Every return, repeated or concurrent, means the reservation of this lease has left the slot.
    pub fn release(&self) {
        // Slot lock before the flag: a second caller cannot see `released` while the first has yet to vacate.
        let mut slot = lock(&self.slot);
        if !self.released.swap(true, Ordering::SeqCst) { *slot = None; }
    }
}

impl Drop for OpenLease {
    fn drop(&mut self) { self.release(); }
}
