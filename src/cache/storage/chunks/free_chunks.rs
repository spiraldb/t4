#[cfg(verus_only)]
use vstd::prelude::*;

use crate::cache::ChunkId;

#[cfg_attr(verus_only, verus_verify)]
#[derive(Debug)]
pub(super) struct FreeChunks {
    /// The bits past the last chunk are set, so no allocation finds them.
    taken: Vec<u64>,
    chunk_count: u32,
    free_count: u32,
    cursor: usize,
    closed: bool,
}

#[cfg(verus_only)]
verus! {
impl View for FreeChunks {
    type V = Set<int>;

    closed spec fn view(&self) -> Set<int> {
        Self::free_in(self.chunk_count, self.taken@)
    }
}
} // verus!

#[cfg_attr(verus_only, verus_verify)]
impl FreeChunks {
    #[cfg(verus_only)]
    verus_impl! {
        pub(super) closed spec fn chunks(self) -> Set<int> {
            Set::range(0, self.chunk_count as int)
        }

        pub(super) closed spec fn spec_is_closed(&self) -> bool {
            self.closed
        }

        spec fn free_in(chunk_count: u32, taken: Seq<u64>) -> Set<int> {
            Set::range(0, chunk_count as int).filter(|chunk: int| !Self::is_taken(taken, chunk))
        }

        spec fn is_taken(taken: Seq<u64>, chunk: int) -> bool {
            (taken[chunk / 64] >> (chunk % 64) as u64) & 1 == 1
        }

        /// The words hold the tier's chunks, and their bits past it are set.
        spec fn padded(chunk_count: u32, taken: Seq<u64>) -> bool {
            &&& chunk_count <= taken.len() * 64 < chunk_count + 64
            &&& forall|chunk: int|
                chunk_count <= chunk < taken.len() * 64 ==> #[trigger] Self::is_taken(taken, chunk)
        }

        pub(super) closed spec fn wf(self) -> bool {
            &&& Self::padded(self.chunk_count, self.taken@)
            &&& self.free_count == self@.len()
            &&& self.taken@.len() == 0 || self.cursor < self.taken@.len()
        }
    }

    const WORD_BITS: usize = u64::BITS as usize;

    #[cfg_attr(verus_only, verus_spec(free =>
        ensures
            free.wf(),
            free@ == Set::range(0, chunk_count as int),
            !free.is_closed(),
    ))]
    pub(super) fn new(chunk_count: u32) -> Self {
        let chunks = chunk_count as usize;
        let used_in_last_word = chunks % Self::WORD_BITS;
        // `chunks.div_ceil(Self::WORD_BITS)`, which Verus has no spec for.
        let words = chunks / Self::WORD_BITS + if used_in_last_word == 0 { 0 } else { 1 };
        let mut taken = vec![0; words];
        if used_in_last_word != 0 {
            taken[chunks / Self::WORD_BITS] = u64::MAX << used_in_last_word;
        }
        #[cfg(verus_only)]
        proof! {
            Self::lemma_fresh(chunk_count, taken@);
        }
        Self {
            taken,
            chunk_count,
            free_count: chunk_count,
            cursor: 0,
            closed: false,
        }
    }

    #[cfg_attr(verus_only, verus_spec(chunk =>
        requires
            old(self).wf(),
        ensures
            final(self).wf(),
            match chunk {
                Some(chunk) => !old(self).is_closed()
                    && old(self)@.contains(chunk@ as int)
                    && final(self)@ == old(self)@.remove(chunk@ as int),
                None => final(self)@ == old(self)@
                    && (old(self)@.is_empty() || old(self).is_closed()),
            },
            final(self).is_closed() == old(self).is_closed(),
    ))]
    pub(super) fn allocate(&mut self) -> Option<ChunkId> {
        if self.free_count == 0 || self.closed {
            return None;
        }
        let word_index = self.word_with_a_free_chunk();
        let bit = self.taken[word_index].trailing_ones();
        #[cfg(verus_only)]
        proof! {
            Self::lemma_first_clear_bit(self.taken@, word_index as int);
        }
        self.take_bit(
            word_index,
            1 << bit,
            #[cfg(verus_only)]
            verus_exec_expr!(Ghost(word_index * 64 + bit)),
        );
        self.cursor = word_index;
        Some(ChunkId::new((word_index * Self::WORD_BITS) as u32 + bit))
    }

    #[cfg_attr(verus_only, verifier::loop_isolation(false))]
    #[cfg_attr(verus_only, verus_spec(word_index =>
        requires
            self.wf(),
            self.free_count > 0,
        ensures
            word_index < self.taken@.len(),
            self.taken@[word_index as int] != u64::MAX,
    ))]
    fn word_with_a_free_chunk(&self) -> usize {
        #[cfg(verus_only)]
        proof! {
            self.lemma_a_word_has_a_free_chunk();
        }
        let mut word_index = self.cursor;
        #[cfg_attr(verus_only, verus_spec(
            invariant
                word_index < self.taken@.len(),
            decreases self.words_to_a_free_chunk(word_index as int),
        ))]
        while self.taken[word_index] == u64::MAX {
            word_index = if word_index + 1 == self.taken.len() {
                0
            } else {
                word_index + 1
            };
        }
        word_index
    }

    #[cfg_attr(verus_only, verus_spec(
        requires
            old(self).wf(),
        ensures
            final(self).wf(),
            final(self)@ == old(self)@,
            final(self).is_closed(),
    ))]
    pub(super) fn close(&mut self) {
        self.closed = true;
    }

    #[cfg_attr(verus_only, verifier::when_used_as_spec(spec_is_closed))]
    #[cfg_attr(verus_only, verus_spec(closed =>
        ensures
            closed == self.spec_is_closed(),
    ))]
    pub(super) fn is_closed(&self) -> bool {
        self.closed
    }

    #[cfg_attr(verus_only, verus_spec(
        requires
            old(self).wf(),
            old(self)@.contains(chunk@ as int),
        ensures
            final(self).wf(),
            final(self)@ == old(self)@.remove(chunk@ as int),
            final(self).is_closed() == old(self).is_closed(),
    ))]
    pub(super) fn take(&mut self, chunk: ChunkId) {
        let (word_index, mask) = self.bit_of(chunk);
        assert_eq!(self.taken[word_index] & mask, 0, "{chunk:?} taken twice");
        self.take_bit(
            word_index,
            mask,
            #[cfg(verus_only)]
            verus_exec_expr!(Ghost(chunk@ as int)),
        );
    }

    /// The next allocation starts here: in a full cache, frees and allocations take turns.
    #[cfg_attr(verus_only, verus_spec(
        requires
            old(self).wf(),
            old(self).chunks().contains(chunk@ as int),
            !old(self)@.contains(chunk@ as int),
        ensures
            final(self).wf(),
            final(self)@ == old(self)@.insert(chunk@ as int),
            final(self).is_closed() == old(self).is_closed(),
    ))]
    pub(super) fn free(&mut self, chunk: ChunkId) {
        let (word_index, mask) = self.bit_of(chunk);
        assert_ne!(self.taken[word_index] & mask, 0, "{chunk:?} freed twice");
        self.taken[word_index] &= !mask;
        #[cfg(verus_only)]
        proof! {
            Self::lemma_free_bit(old(self).taken@, self.chunk_count, chunk@ as int);
        }
        self.free_count += 1;
        self.cursor = word_index;
    }

    #[cfg_attr(verus_only, verus_spec(
        requires
            old(self).wf(),
            old(self)@.contains(chunk@),
            word_index == chunk@ / 64,
            mask == 1u64 << (chunk@ % 64) as u64,
        ensures
            final(self).wf(),
            final(self)@ == old(self)@.remove(chunk@),
            final(self).cursor == old(self).cursor,
            final(self).taken@.len() == old(self).taken@.len(),
            final(self).is_closed() == old(self).is_closed(),
    ))]
    fn take_bit(&mut self, word_index: usize, mask: u64, #[cfg(verus_only)] chunk: Ghost<int>) {
        self.taken[word_index] |= mask;
        #[cfg(verus_only)]
        proof! {
            Self::lemma_take_bit(old(self).taken@, self.chunk_count, chunk@);
        }
        self.free_count -= 1;
    }

    #[cfg_attr(verus_only, verus_spec(bit =>
        requires
            self.wf(),
            chunk@ < self.chunk_count,
        ensures
            bit.0 == chunk@ / 64,
            bit.0 < self.taken@.len(),
            bit.1 == 1u64 << (chunk@ % 64) as u64,
            (self.taken@[bit.0 as int] & bit.1 == 0) == !Self::is_taken(self.taken@, chunk@ as int),
    ))]
    fn bit_of(&self, chunk: ChunkId) -> (usize, u64) {
        // Padding bits are set: freeing one would hand out a chunk that doesn't exist.
        assert!(
            chunk.index() < self.chunk_count,
            "{chunk:?} is past the tier's {} chunks",
            self.chunk_count
        );
        let index = chunk.index() as usize;
        #[cfg(verus_only)]
        proof! {
            Self::lemma_mask(self.taken@[(index / 64) as int], (index % 64) as u64);
        }
        (index / Self::WORD_BITS, 1u64 << (index % Self::WORD_BITS))
    }
}

#[cfg(verus_only)]
verus! {
mod proofs {
    use super::*;

    impl FreeChunks {
        pub(super) proof fn lemma_fresh(chunk_count: u32, taken: Seq<u64>)
            requires
                chunk_count <= taken.len() * 64 < chunk_count + 64,
                forall|word: int|
                    0 <= word < taken.len() ==> #[trigger] taken[word] == if word * 64 + 64
                        <= chunk_count {
                        0
                    } else {
                        u64::MAX << (chunk_count % 64) as u64
                    },
            ensures
                Self::padded(chunk_count, taken),
                Self::free_in(chunk_count, taken) == Set::range(0, chunk_count as int),
        {
            assert forall|chunk: int|
                0 <= chunk < taken.len() * 64 implies #[trigger] Self::is_taken(taken, chunk) == (
            chunk >= chunk_count) by {
                let (word, bit) = (taken[chunk / 64], (chunk % 64) as u64);
                let used = (chunk_count % 64) as u64;
                if chunk / 64 * 64 + 64 <= chunk_count {
                    assert((word >> bit) & 1 == 0) by (bit_vector)
                        requires
                            word == 0,
                    ;
                } else {
                    assert(((word >> bit) & 1 == 1) == (bit >= used)) by (bit_vector)
                        requires
                            word == u64::MAX << used,
                            used < 64,
                            bit < 64,
                    ;
                }
            }
            assert(Self::free_in(chunk_count, taken) =~= Set::range(0, chunk_count as int));
        }

        pub(super) open spec fn word_of_a_free_chunk(self) -> int {
            self@.choose() / 64
        }

        pub(super) open spec fn words_to_a_free_chunk(self, word: int) -> int {
            let target = self.word_of_a_free_chunk();
            if word <= target {
                target - word
            } else {
                target + self.taken@.len() - word
            }
        }

        pub(super) proof fn lemma_a_word_has_a_free_chunk(self)
            requires
                self.wf(),
                self.free_count > 0,
            ensures
                0 <= self.word_of_a_free_chunk() < self.taken@.len(),
                self.taken@[self.word_of_a_free_chunk()] != u64::MAX,
        {
            let chunk = self@.choose();
            assert(self@.len() != 0);
            assert(self@.contains(chunk));
            let (word, bit) = (self.taken@[chunk / 64], (chunk % 64) as u64);
            assert(word != u64::MAX) by (bit_vector)
                requires
                    (word >> bit) & 1 != 1,
                    bit < 64,
            ;
        }

        pub(super) proof fn lemma_first_clear_bit(taken: Seq<u64>, word: int)
            requires
                0 <= word < taken.len(),
                taken[word] != u64::MAX,
            ensures
                taken[word].trailing_ones() < 64,
                !Self::is_taken(taken, word * 64 + taken[word].trailing_ones()),
        {
            broadcast use vstd::std_specs::bits::axiom_u64_trailing_ones;

        }

        proof fn lemma_update_bit(taken: Seq<u64>, after: Seq<u64>, chunk: int, take: bool)
            requires
                0 <= chunk < taken.len() * 64,
                ({
                    let mask = 1u64 << (chunk % 64) as u64;
                    let word = taken[chunk / 64];
                    after == taken.update(chunk / 64, if take { word | mask } else { word & !mask })
                }),
            ensures
                forall|other: int| 0 <= other < taken.len() * 64 ==>
                    #[trigger] Self::is_taken(after, other) ==
                        (if other == chunk { take } else { Self::is_taken(taken, other) }),
        {
            let bit = (chunk % 64) as u64;
            let mask = 1u64 << bit;
            let word = taken[chunk / 64];
            let updated = after[chunk / 64];
            assert forall|other: int| 0 <= other < taken.len() * 64 implies
                #[trigger] Self::is_taken(after, other) == (if other == chunk { take } else { Self::is_taken(taken, other) }) by {
                if other / 64 == chunk / 64 {
                    let other_bit = (other % 64) as u64;
                    assert(((updated >> other_bit) & 1 == 1) <==>
                        (if other_bit == bit { take } else { (word >> other_bit) & 1 == 1 })) by (bit_vector)
                        requires
                            updated == (if take { word | mask } else { word & !mask }),
                            mask == 1u64 << bit, bit < 64, other_bit < 64;
                }
            }
        }

        pub(super) proof fn lemma_take_bit(taken: Seq<u64>, chunk_count: u32, chunk: int)
            requires
                Self::padded(chunk_count, taken),
                Self::free_in(chunk_count, taken).contains(chunk),
            ensures
                ({
                    let word = taken[chunk / 64] | (1u64 << (chunk % 64) as u64);
                    let after = taken.update(chunk / 64, word);
                    &&& Self::padded(chunk_count, after)
                    &&& Self::free_in(chunk_count, after) == Self::free_in(
                        chunk_count,
                        taken,
                    ).remove(chunk)
                }),
        {
            let word = taken[chunk / 64] | (1u64 << (chunk % 64) as u64);
            let after = taken.update(chunk / 64, word);
            Self::lemma_update_bit(taken, after, chunk, true);
            assert(Self::free_in(chunk_count, after) =~= Self::free_in(chunk_count, taken).remove(chunk));
        }

        pub(super) proof fn lemma_free_bit(taken: Seq<u64>, chunk_count: u32, chunk: int)
            requires
                Self::padded(chunk_count, taken),
                0 <= chunk < chunk_count,
                !Self::free_in(chunk_count, taken).contains(chunk),
            ensures
                ({
                    let word = taken[chunk / 64] & !(1u64 << (chunk % 64) as u64);
                    let after = taken.update(chunk / 64, word);
                    &&& Self::padded(chunk_count, after)
                    &&& Self::free_in(chunk_count, after) == Self::free_in(
                        chunk_count,
                        taken,
                    ).insert(chunk)
                    &&& Self::free_in(chunk_count, taken).len() < chunk_count
                }),
        {
            let bit = (chunk % 64) as u64;
            let mask = 1u64 << bit;
            let after = taken.update(chunk / 64, taken[chunk / 64] & !mask);
            Self::lemma_update_bit(taken, after, chunk, false);
            assert(Self::free_in(chunk_count, after) =~= Self::free_in(chunk_count, taken).insert(chunk));
            vstd::set_lib::lemma_len_subset(
                Self::free_in(chunk_count, after),
                Set::range(0, chunk_count as int),
            );
        }

        pub(super) proof fn lemma_mask(word: u64, bit: u64)
            requires
                bit < 64,
            ensures
                (word & (1u64 << bit) == 0) == ((word >> bit) & 1 != 1),
        {
            assert((word & (1u64 << bit) == 0) == ((word >> bit) & 1 != 1)) by (bit_vector)
                requires
                    bit < 64,
            ;
        }
    }

}
} // verus!

impl FreeChunks {
    #[cfg(test)]
    pub(super) fn free_count(&self) -> u32 {
        self.free_count
    }

    pub(super) fn allocate_masked(
        &mut self,
        skip_if_free_at_most: Option<u32>,
        preferred: (usize, impl Fn(usize) -> u64),
        fallback: (usize, impl Fn(usize) -> u64),
        accept: impl FnMut(ChunkId) -> bool,
    ) -> Result<ChunkId, u32> {
        if self.free_count == 0
            || self.closed
            || skip_if_free_at_most.is_some_and(|known| self.free_count <= known)
        {
            return Err(self.free_count);
        }
        // Both scans and the count on a miss share one snapshot of the free set.
        let chunk = self
            .find_masked(preferred, |_| true)
            .or_else(|| self.find_masked(fallback, accept))
            .ok_or(self.free_count)?;
        self.take(chunk);
        Ok(chunk)
    }

    fn find_masked(
        &self,
        (words, mask_word): (usize, impl Fn(usize) -> u64),
        mut accept: impl FnMut(ChunkId) -> bool,
    ) -> Option<ChunkId> {
        let limit = words.min(self.taken.len());
        if limit == 0 {
            return None;
        }
        let start = self.cursor % limit;
        for offset in 0..limit {
            let word_index = (start + offset) % limit;
            let mut candidates = !self.taken[word_index] & mask_word(word_index);
            while candidates != 0 {
                let bit = candidates.trailing_zeros();
                let chunk = ChunkId::new((word_index * Self::WORD_BITS) as u32 + bit);
                if accept(chunk) {
                    return Some(chunk);
                }
                candidates &= candidates - 1;
            }
        }
        None
    }

    #[cfg(any(
        all(test, feature = "shuttle"),
        feature = "__fuzz",
        feature = "simulation"
    ))]
    pub(super) fn is_free(&self, chunk: ChunkId) -> bool {
        let (word_index, mask) = self.bit_of(chunk);
        self.taken[word_index] & mask == 0
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Allocations cross words, and the last word has padding.
    const CHUNKS: u32 = 2 * 64 + 5;

    #[test]
    #[should_panic(expected = "freed twice")]
    fn freeing_a_free_chunk_panics() {
        let mut free = FreeChunks::new(CHUNKS);
        let chunk = free.allocate().unwrap();
        free.free(chunk);
        free.free(chunk);
    }

    #[test]
    #[should_panic(expected = "past the tier")]
    fn freeing_a_padding_bit_panics() {
        let mut free = FreeChunks::new(CHUNKS);
        free.free(ChunkId::new(CHUNKS));
    }

    #[test]
    fn allocate_masked_gates_skip_mask_reads() {
        let mut free = FreeChunks::new(4);
        assert_eq!(
            free.allocate_masked(
                Some(4),
                (1, |_| panic!("skip gate failed")),
                (1, |_| panic!("fallback")),
                |_| true
            ),
            Err(4)
        );
        for _ in 0..4 {
            assert!(free.allocate().is_some());
        }
        assert_eq!(
            free.allocate_masked(
                None,
                (1, |_| panic!("empty gate failed")),
                (1, |_| panic!("fallback")),
                |_| true
            ),
            Err(0)
        );
    }
}
