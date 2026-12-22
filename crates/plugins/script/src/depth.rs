//! How deep the values of a script are nested.
//!
//! Rhai copies, measures and frees a value on the stack, one call inside the other, and a
//! script can nest values as deep as its time allows. Nothing says how deep they are, but
//! rhai goes through a value each time it is changed, so the stack does: [`Gauge`] writes
//! to it well below what a script needs, and looks from time to time whether that is still
//! there. What a level takes, which depends on the platform and the build, does not matter.

/// Stack a script may use. Before scripts had a thread of their own they had 2 MiB, so no
/// script that worked comes close.
const MAX_USED: usize = 16 * 1024 * 1024;

/// Stack of the thread the scripts run on. Going through a value to compare it or to print
/// it takes several times what rhai takes to measure it, and it can still grow between two
/// looks at the gauge. Only the part that is used takes memory.
pub(crate) const STACK: usize = 16 * MAX_USED;

/// Words written: more than one call takes, so none can step over them.
const WORDS: usize = 512;

const MARK: usize = 0x5a5a_a5a5;

/// Tells when the stack of the current thread was used past [`MAX_USED`].
#[derive(Debug)]
pub(crate) struct Gauge {
    /// Address of the first word.
    at: usize,
}

impl Gauge {
    /// Must be called on a thread with a [`STACK`], near its start, and used on it only.
    pub(crate) fn new() -> Self {
        let here = 0u8;
        let used = &raw const here as usize;
        Self {
            at: (used - MAX_USED) & !(align_of::<usize>() - 1),
        }
    }

    fn words(&self) -> impl Iterator<Item = *mut usize> {
        let first = std::ptr::with_exposed_provenance_mut::<usize>(self.at);
        (0..WORDS).map(move |i| first.wrapping_add(i))
    }

    /// Forget what the stack was used for so far.
    pub(crate) fn reset(&self) {
        for word in self.words() {
            // SAFETY: the address is aligned and inside the stack of this thread, which is
            // mapped as a whole. It is far below what is in use, so it holds nothing.
            unsafe { word.write_volatile(MARK) };
        }
    }

    /// Whether the stack was used past the gauge since [`Self::reset`].
    pub(crate) fn is_passed(&self) -> bool {
        // SAFETY: as above. Volatile, for the calls that wrote there are not visible here.
        self.words()
            .any(|word| unsafe { word.read_volatile() } != MARK)
    }
}
