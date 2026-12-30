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

        pub(super) closed spec fn next_word(self) -> usize {
            self.cursor
        }

        spec fn free_in(chunk_count: u32, taken: Seq<u64>) -> Set<int> {
            Set::range(0, chunk_count as int).filter(|chunk: int| !Self::is_taken(taken, chunk))
        }

        spec fn is_taken(taken: Seq<u64>, chunk: int) -> bool {
            (taken[chunk / 64] >> (chunk % 64) as u64) & 1 == 1
        }

        pub(super) open spec fn mask_contains<M: Fn(usize) -> u64>(
            mask: (usize, M), chunk: ChunkId,
        ) -> bool {
            let word = (chunk@ / 64) as usize;
            &&& word < mask.0
            &&& exists|m: u64| #[trigger] call_ensures(mask.1, (word,), m)
                && (m >> (chunk@ % 64) as u64) & 1 == 1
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
            free.chunks() == Set::range(0, chunk_count as int),
            free@ == free.chunks(),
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
            final(self).chunks() == old(self).chunks(),
            match chunk {
                Some(chunk) => !old(self).is_closed()
                    && old(self)@.contains(chunk@ as int)
                    && final(self)@ == old(self)@.remove(chunk@ as int),
                None => final(self)@ == old(self)@
                    && (old(self)@.is_empty() || old(self).is_closed()),
            },
            final(self).is_closed() == old(self).is_closed(),
    ))]
    #[expect(
        clippy::cast_possible_truncation,
        reason = "The tier limits chunk indices and counts to u32."
    )]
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

    /// The `check_masked` property model verifies rotational scan order and miss completeness.
    #[cfg_attr(verus_only, verus_spec(result =>
        requires
            old(self).wf(),
            forall|i: usize| i < preferred.0 ==> #[trigger] preferred.1.requires((i,)),
            forall|i: usize| i < fallback.0 ==> #[trigger] fallback.1.requires((i,)),
            forall|f: A, chunk: ChunkId| old(self)@.contains(chunk@ as int) ==>
                #[trigger] f.requires((chunk,)),
        ensures
            final(self).wf(),
            final(self).chunks() == old(self).chunks(),
            final(self).is_closed() == old(self).is_closed(),
            match result {
                Ok(chunk) => !old(self).is_closed()
                    && old(self)@.len() > skip_if_free_at_most.unwrap_or(0)
                    && old(self)@.contains(chunk@ as int)
                    && (Self::mask_contains(preferred, chunk)
                        || (Self::mask_contains(fallback, chunk)
                            && exists|f: A| #[trigger] call_ensures(f, (chunk,), true)))
                    && final(self)@ == old(self)@.remove(chunk@ as int)
                    && final(self).next_word() == chunk@ / 64,
                Err(count) => final(self)@ == old(self)@
                    && count == old(self)@.len()
                    && final(self).next_word() == old(self).next_word(),
            },
    ))]
    pub(super) fn allocate_masked<A: FnMut(ChunkId) -> bool>(
        &mut self,
        skip_if_free_at_most: Option<u32>,
        preferred: (usize, impl Fn(usize) -> u64),
        fallback: (usize, impl Fn(usize) -> u64),
        accept: A,
    ) -> Result<ChunkId, u32> {
        if self.closed || self.free_count <= skip_if_free_at_most.unwrap_or(0) {
            return Err(self.free_count);
        }
        // Both scans and the count on a miss share one snapshot of the free set.
        let chunk = if let Some(chunk) = self.find_masked(preferred, None::<A>) {
            chunk
        } else if let Some(chunk) = self.find_masked(fallback, Some(accept)) {
            chunk
        } else {
            return Err(self.free_count);
        };
        self.take(chunk);
        self.cursor = (chunk.index() as usize) / Self::WORD_BITS;
        Ok(chunk)
    }

    #[cfg_attr(verus_only, verifier::loop_isolation(false))]
    #[cfg_attr(verus_only, verus_spec(found =>
        requires
            self.wf(),
            forall|i: usize| i < mask.0 ==> #[trigger] mask.1.requires((i,)),
            forall|f: A, chunk: ChunkId| self@.contains(chunk@ as int) ==>
                #[trigger] f.requires((chunk,)),
        ensures
            found.is_some() ==> {
                let chunk = found.unwrap();
                &&& self@.contains(chunk@ as int)
                &&& Self::mask_contains(mask, chunk)
                // Earlier probes can change the state of the FnMut callback.
                &&& accept.is_none() || exists|f: A| #[trigger] call_ensures(f, (chunk,), true)
            },
    ))]
    #[expect(
        clippy::cast_possible_truncation,
        reason = "The tier limits chunk indices and counts to u32."
    )]
    fn find_masked<A: FnMut(ChunkId) -> bool>(
        &self,
        mask: (usize, impl Fn(usize) -> u64),
        mut accept: Option<A>,
    ) -> Option<ChunkId> {
        let (words, mask_word) = mask;
        let limit = words.min(self.taken.len());
        if limit == 0 {
            return None;
        }
        let start = self.cursor % limit;
        #[cfg(verus_only)]
        let needs_check = verus_exec_expr!(Ghost(accept.is_some()));
        #[cfg_attr(verus_only, verus_spec(invariant accept.is_some() == needs_check@))]
        for offset in 0..limit {
            let word_index = (start + offset) % limit;
            let taken = self.taken[word_index];
            let allowed = mask_word(word_index);
            let mut candidates = !taken & allowed;
            #[cfg(verus_only)]
            proof! { assert((!taken & allowed) & (taken | !allowed) == 0) by (bit_vector); }
            #[cfg_attr(verus_only, verus_spec(
                invariant
                    candidates & (taken | !allowed) == 0,
                    accept.is_some() == needs_check@,
                decreases candidates,
            ))]
            while candidates != 0 {
                let bit = candidates.trailing_zeros();
                #[cfg(verus_only)]
                proof! {
                    broadcast use vstd::std_specs::bits::axiom_u64_trailing_zeros;
                    assert((taken >> (bit as u64)) & 1 == 0
                        && (allowed >> (bit as u64)) & 1 == 1) by (bit_vector)
                        requires candidates & (taken | !allowed) == 0, bit < 64,
                            (candidates >> (bit as u64)) & 1 == 1;
                    assert(!Self::is_taken(self.taken@, word_index * 64 + bit));
                    let next = candidates & sub(candidates, 1u64);
                    assert(next < candidates && next & (taken | !allowed) == 0) by (bit_vector)
                        requires candidates != 0, candidates & (taken | !allowed) == 0,
                            next == candidates & sub(candidates, 1u64);
                }
                let chunk = ChunkId::new((word_index * Self::WORD_BITS) as u32 + bit);
                let Some(check) = &mut accept else {
                    return Some(chunk);
                };
                if check(chunk) {
                    return Some(chunk);
                }
                candidates &= candidates - 1;
            }
        }
        None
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
            final(self).chunks() == old(self).chunks(),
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
            final(self).chunks() == old(self).chunks(),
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
            final(self).chunks() == old(self).chunks(),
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
            final(self).chunks() == old(self).chunks(),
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

    #[cfg(any(test, feature = "__fuzz", feature = "simulation"))]
    pub(super) fn is_free(&self, chunk: ChunkId) -> bool {
        let (word_index, mask) = self.bit_of(chunk);
        self.taken[word_index] & mask == 0
    }
}

#[cfg(test)]
#[expect(
    clippy::cast_possible_truncation,
    reason = "The test fixtures use bounded ranges and low bytes for data patterns."
)]
mod tests {
    use std::collections::BTreeSet;

    use super::*;

    /// Allocations cross words, and the last word has padding.
    const CHUNKS: u32 = 2 * 64 + 5;

    struct FreeSet {
        chunks: BTreeSet<u32>,
        words: usize,
        cursor: usize,
        closed: bool,
    }

    impl FreeSet {
        // Walk chunk IDs in circular order, independent of the allocator's bitmap scan.
        fn candidates(&self, mask: &[u64]) -> impl Iterator<Item = u32> {
            let words = mask.len().min(self.words);
            let first = (self.cursor % words.max(1) * 64) as u32;
            self.chunks
                .range(first..)
                .chain(self.chunks.range(..first))
                .copied()
                .filter(move |&id| {
                    mask.get(id as usize / 64)
                        .is_some_and(|word| word & (1 << (id % 64)) != 0)
                })
        }

        fn check_masked(
            &mut self,
            free: &mut FreeChunks,
            skip: Option<u32>,
            preferred: &[u64],
            fallback: &[u64],
            accept: impl Fn(u32) -> bool,
        ) {
            let count = self.chunks.len() as u32;
            let mut probes = Vec::new();
            let expected = if self.closed || skip.is_some_and(|limit| count <= limit) {
                None
            } else {
                self.candidates(preferred).next().or_else(|| {
                    self.candidates(fallback).find(|&id| {
                        probes.push(id);
                        accept(id)
                    })
                })
            };
            let mut actual_probes = Vec::new();
            let result = free.allocate_masked(
                skip,
                (preferred.len(), |i| preferred[i]),
                (fallback.len(), |i| fallback[i]),
                |chunk| {
                    actual_probes.push(chunk.index());
                    accept(chunk.index())
                },
            );
            assert_eq!(actual_probes, probes);
            assert_eq!(result.map(ChunkId::index), expected.ok_or(count));
            if let Some(id) = expected {
                self.chunks.remove(&id);
                self.cursor = id as usize / 64;
            }
        }
    }

    #[test]
    fn masked_allocation_resumes_at_the_selected_word_after_restore() {
        let mut free = FreeChunks::new(CHUNKS);
        free.take(ChunkId::new(128));
        assert_eq!(free.cursor, 0);
        let selected =
            free.allocate_masked(None, (3, |i| u64::from(i == 1)), (0, |_| 0), |_| false);
        assert_eq!(selected, Ok(ChunkId::new(64)));
        assert_eq!(free.allocate(), Some(ChunkId::new(65)));
        let fallback = free.allocate_masked(None, (0, |_| 0), (3, |_| u64::MAX), |chunk| {
            chunk.index() >= 128
        });
        assert_eq!(fallback, Ok(ChunkId::new(129)));
        assert_eq!(free.allocate(), Some(ChunkId::new(130)));
    }

    #[test]
    fn allocate_masked_matches_free_set_across_word_boundaries() {
        arbtest::arbtest(|u| {
            for capacity in [0u32, 1, 63, 64, 65, 127, 128, 129] {
                let mut free = FreeChunks::new(capacity);
                let mut model = FreeSet {
                    chunks: (0..capacity).collect(),
                    words: capacity.div_ceil(64) as usize,
                    cursor: 0,
                    closed: false,
                };
                let all = [u64::MAX; 3];
                if capacity > 1 {
                    // Start in the last word. Wrap to bit zero despite an overlapping fallback.
                    let last = ChunkId::new(capacity - 1);
                    free.take(last);
                    free.free(last);
                    model.cursor = model.words - 1;
                    model.check_masked(&mut free, None, &[1, 0, 0], &all, |_| false);
                    model.check_masked(&mut free, None, &[], &all[..1], |id| id == 3);
                }
                for step in 0..128 {
                    if step == 120 {
                        free.close();
                        model.closed = true;
                    }
                    let count = model.chunks.len() as u32;
                    match u.choose_index(4)? {
                        0 => {
                            let next = model.candidates(&all).next().filter(|_| !model.closed);
                            assert_eq!(free.allocate().map(ChunkId::index), next);
                            if let Some(id) = next {
                                model.chunks.remove(&id);
                                model.cursor = id as usize / 64;
                            }
                        }
                        1 if capacity > 0 => {
                            let id = u.int_in_range(0..=capacity - 1)?;
                            if model.chunks.remove(&id) {
                                free.take(ChunkId::new(id));
                            } else {
                                free.free(ChunkId::new(id));
                                model.chunks.insert(id);
                                model.cursor = id as usize / 64;
                            }
                        }
                        _ => {
                            let skip = *u.choose(&[
                                None,
                                Some(count),
                                count.checked_sub(1),
                                Some(count + 1),
                            ])?;
                            let preferred = u.arbitrary::<[u64; 3]>()?;
                            let fallback = u.arbitrary::<[u64; 3]>()?;
                            let accepted = u.arbitrary::<u8>()?;
                            model.check_masked(
                                &mut free,
                                skip,
                                &preferred[..u.choose_index(4)?],
                                &fallback[..u.choose_index(4)?],
                                |id| accepted & (1 << (id % 8)) != 0,
                            );
                        }
                    }
                    assert_eq!(free.free_count(), model.chunks.len() as u32);
                    assert_eq!(free.is_closed(), model.closed);
                    assert_eq!(free.cursor, model.cursor);
                    let observed = (0..capacity).filter(|&id| free.is_free(ChunkId::new(id)));
                    assert!(observed.eq(model.chunks.iter().copied()));
                }
            }
            Ok(())
        })
        .size_min(1 << 16);
    }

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
