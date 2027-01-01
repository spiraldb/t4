use loom::cell::UnsafeCell;
use loom::sync::Arc;
use loom::sync::atomic::AtomicBool;
use loom::sync::atomic::AtomicU32 as LoomAtomicU32;
use loom::sync::atomic::Ordering as LoomOrdering;
use loom::thread;

use super::*;
use crate::cache::FileVersionId;

fn block(id: u64) -> BlockKey {
    BlockKey::new(FileVersionId::new(id), 0)
}

#[test]
fn loom_caller_pins_first_promotion_races_unpublish() {
    loom::model(|| {
        let chunk = ChunkId::new(0);
        let pins = Arc::new(CallerPins::new(2));
        pins.warm_for_test(chunk);
        let published = Arc::new(AtomicBool::new(true));
        let holds = Arc::new(LoomAtomicU32::new(1));

        let evict_pins = Arc::clone(&pins);
        let evict_published = Arc::clone(&published);
        let evict_holds = Arc::clone(&holds);
        let evict = thread::spawn(move || {
            evict_published.store(false, LoomOrdering::Release);
            evict_pins.drain_chunk(chunk, |_| {
                assert_eq!(evict_holds.fetch_sub(1, LoomOrdering::AcqRel), 1);
            });
        });

        // A table pin predates eviction. Promotion can adopt it even after unpublish.
        let PromoteOutcome::AdoptedAndStriped { stripe } = pins.try_promote_or_join(
            chunk,
            block(1),
            0,
            |_, _| published.load(LoomOrdering::Acquire),
            |_| {},
            |_| panic!("the first stripe still owns the hold"),
        ) else {
            panic!("the only promoter must adopt the pin");
        };
        pins.release_striped(stripe, chunk, |_| {
            assert_eq!(holds.fetch_sub(1, LoomOrdering::AcqRel), 1);
        });
        evict.join().unwrap();
        assert_eq!(holds.load(LoomOrdering::Acquire), 0);
        assert_eq!(
            pins.ctrls[0].phase.load(Ordering::Acquire),
            ChunkCtrl::UNSTRIPED
        );
        assert_eq!(pins.free_tokens.load(Ordering::Acquire), pins.limit());
    });
}

#[test]
fn loom_caller_pins_striped_read_and_eviction_drain_preserve_exclusivity() {
    loom::model(|| {
        let pins = Arc::new(CallerPins::new(2));
        pins.warm_for_test(ChunkId::new(0));
        let published = Arc::new(AtomicBool::new(true));
        let table_holds = Arc::new(LoomAtomicU32::new(1));
        let payload = Arc::new(UnsafeCell::new(77u64));

        // Pre-promote chunk 0 into STRIPED mode on stripe 0 and join stripe 1, then release
        // both initial readers so chunk 0 sits parked with both stripes enabled.
        for expected_stripe in [0usize, 1] {
            match pins.try_promote_or_join(
                ChunkId::new(0),
                block(1),
                expected_stripe,
                |_, _| published.load(LoomOrdering::Acquire),
                |_| {},
                |_| {
                    table_holds.fetch_sub(1, LoomOrdering::AcqRel);
                },
            ) {
                PromoteOutcome::AdoptedAndStriped { stripe }
                | PromoteOutcome::JoinedExisting { stripe } => {
                    assert_eq!(usize::from(stripe), expected_stripe);
                    pins.release_striped(stripe, ChunkId::new(0), |_| {
                        table_holds.fetch_sub(1, LoomOrdering::AcqRel);
                    });
                }
                PromoteOutcome::AdoptedUnstriped => unreachable!("chunk pre-warmed"),
                PromoteOutcome::Exhausted => panic!("setup promotion/join must succeed"),
            }
        }
        assert_eq!(table_holds.load(LoomOrdering::Acquire), 1);

        // The reader on stripe 1 races eviction. The evictor can overwrite the
        // payload only after the last table hold ends.
        let r_pins = Arc::clone(&pins);
        let r_pub = Arc::clone(&published);
        let r_holds = Arc::clone(&table_holds);
        let r_payload = Arc::clone(&payload);
        let reader = thread::spawn(move || {
            // Explicitly use stripe 1 to exercise cross-stripe fast acquire vs eviction drain.
            if let Some(stripe) = r_pins.try_acquire_striped_on(
                1,
                ChunkId::new(0),
                block(1),
                |_, _| r_pub.load(LoomOrdering::Acquire),
                |_| {
                    r_holds.fetch_sub(1, LoomOrdering::AcqRel);
                },
            ) {
                let val = r_payload.with(|ptr| unsafe { *ptr });
                assert_eq!(val, 77);
                r_pins.release_striped(stripe, ChunkId::new(0), |_| {
                    r_holds.fetch_sub(1, LoomOrdering::AcqRel);
                });
            }
        });

        let e_pins = Arc::clone(&pins);
        let e_pub = Arc::clone(&published);
        let e_holds = Arc::clone(&table_holds);
        let e_payload = Arc::clone(&payload);
        let evictor = thread::spawn(move || {
            e_pub.store(false, LoomOrdering::Release);
            e_pins.drain_chunk(ChunkId::new(0), |_| {
                e_holds.fetch_sub(1, LoomOrdering::AcqRel);
            });
            if e_holds.load(LoomOrdering::Acquire) == 0 {
                e_payload.with_mut(|ptr| unsafe { *ptr = 99 });
            }
        });

        reader.join().unwrap();
        evictor.join().unwrap();
        assert_eq!(table_holds.load(LoomOrdering::Acquire), 0);
        assert_eq!(pins.pinned_chunks(), 0);
    });
}

#[test]
fn loom_caller_pins_reclaim_idle_chunk_never_exceeds_physical_hold_limit() {
    loom::model(|| {
        // `chunk_count = 2` => `limit = 1`. Promote chunk 0 and park it idle (`table_holds = 1`).
        let pins = Arc::new(CallerPins::new(2));
        pins.warm_for_test(ChunkId::new(0));
        pins.warm_for_test(ChunkId::new(1));
        assert_eq!(pins.limit(), 1);
        let physical_pinned = Arc::new(LoomAtomicU32::new(1));

        let PromoteOutcome::AdoptedAndStriped { stripe } = pins.try_promote_or_join(
            ChunkId::new(0),
            block(1),
            1,
            |_, _| true,
            |_| {},
            |_| {
                physical_pinned.fetch_sub(1, LoomOrdering::AcqRel);
            },
        ) else {
            panic!("initial promote must succeed");
        };
        pins.release_striped(stripe, ChunkId::new(0), |_| {
            physical_pinned.fetch_sub(1, LoomOrdering::AcqRel);
        });
        assert_eq!(physical_pinned.load(LoomOrdering::Acquire), 1);

        // Thread A does fast-path striped acquire/release on chunk 0 while Thread B tries to
        // promote chunk 1 (which must unpin chunk 0 BEFORE adopting chunk 1's shared hold!).
        let p_a = Arc::clone(&pins);
        let phys_a = Arc::clone(&physical_pinned);
        let t_a = thread::spawn(move || {
            let stripe = p_a.current_stripe();
            assert_eq!(stripe, 1);
            if let Some(s) = p_a.try_acquire_striped_on(
                stripe,
                ChunkId::new(0),
                block(1),
                |_, _| true,
                |_| {
                    phys_a.fetch_sub(1, LoomOrdering::AcqRel);
                },
            ) {
                assert!(phys_a.load(LoomOrdering::Acquire) <= 1);
                p_a.release_striped(s, ChunkId::new(0), |_| {
                    phys_a.fetch_sub(1, LoomOrdering::AcqRel);
                });
            }
        });

        let p_b = Arc::clone(&pins);
        let phys_b = Arc::clone(&physical_pinned);
        let t_b = thread::spawn(move || {
            // Only add chunk 1's shared caller-pin hold if promotion actually adopted it!
            match p_b.try_promote_or_join(
                ChunkId::new(1),
                block(2),
                1,
                |_, _| true,
                |_| {},
                |_| {
                    phys_b.fetch_sub(1, LoomOrdering::AcqRel);
                },
            ) {
                PromoteOutcome::AdoptedAndStriped { stripe } => {
                    let prev = phys_b.fetch_add(1, LoomOrdering::AcqRel);
                    assert_eq!(
                        prev, 0,
                        "donor chunk 0 must unpin before chunk 1 adopts shared hold"
                    );
                    p_b.release_striped(stripe, ChunkId::new(1), |_| {
                        phys_b.fetch_sub(1, LoomOrdering::AcqRel);
                    });
                }
                PromoteOutcome::AdoptedUnstriped | PromoteOutcome::JoinedExisting { .. } => {
                    unreachable!()
                }
                PromoteOutcome::Exhausted => {}
            }
        });

        t_a.join().unwrap();
        t_b.join().unwrap();
        assert_eq!(pins.pinned_chunks(), 0);
        assert!(physical_pinned.load(LoomOrdering::Acquire) <= 1);
        for id in 0..2 {
            pins.drain_chunk(ChunkId::new(id), |_| {
                physical_pinned.fetch_sub(1, LoomOrdering::AcqRel);
            });
        }
        assert_eq!(physical_pinned.load(LoomOrdering::Acquire), 0);
    });
}

#[test]
fn loom_caller_pins_concurrent_promotions_donate_single_shared_hold() {
    loom::model(|| {
        let pins = Arc::new(CallerPins::new(2));
        pins.warm_for_test(ChunkId::new(0));
        let table_holds = Arc::new(LoomAtomicU32::new(2)); // 1 ChunkPin per racing caller

        let p1 = Arc::clone(&pins);
        let h1 = Arc::clone(&table_holds);
        let t1 = thread::spawn(move || {
            match p1.try_promote_or_join(
                ChunkId::new(0),
                block(1),
                0,
                |_, _| true,
                |_| {},
                |_| {
                    h1.fetch_sub(1, LoomOrdering::AcqRel);
                },
            ) {
                PromoteOutcome::AdoptedAndStriped { stripe } => stripe,
                PromoteOutcome::JoinedExisting { stripe } => {
                    h1.fetch_sub(1, LoomOrdering::AcqRel);
                    stripe
                }
                PromoteOutcome::AdoptedUnstriped => unreachable!("chunk pre-warmed"),
                PromoteOutcome::Exhausted => panic!("same chunk with limit == 1 must promote"),
            }
        });

        let p2 = Arc::clone(&pins);
        let h2 = Arc::clone(&table_holds);
        let t2 = thread::spawn(move || {
            match p2.try_promote_or_join(
                ChunkId::new(0),
                block(1),
                1,
                |_, _| true,
                |_| {},
                |_| {
                    h2.fetch_sub(1, LoomOrdering::AcqRel);
                },
            ) {
                PromoteOutcome::AdoptedAndStriped { stripe } => stripe,
                PromoteOutcome::JoinedExisting { stripe } => {
                    h2.fetch_sub(1, LoomOrdering::AcqRel);
                    stripe
                }
                PromoteOutcome::AdoptedUnstriped => unreachable!("chunk pre-warmed"),
                PromoteOutcome::Exhausted => panic!("same chunk with limit == 1 must promote"),
            }
        });

        let s1 = t1.join().unwrap();
        let s2 = t2.join().unwrap();
        assert_eq!(table_holds.load(LoomOrdering::Acquire), 1);
        assert_eq!(pins.pinned_chunks(), 1);

        pins.release_striped(s1, ChunkId::new(0), |_| {
            table_holds.fetch_sub(1, LoomOrdering::AcqRel);
        });
        pins.release_striped(s2, ChunkId::new(0), |_| {
            table_holds.fetch_sub(1, LoomOrdering::AcqRel);
        });
        assert_eq!(pins.pinned_chunks(), 0);
        pins.drain_chunk(ChunkId::new(0), |_| {
            table_holds.fetch_sub(1, LoomOrdering::AcqRel);
        });
        assert_eq!(table_holds.load(LoomOrdering::Acquire), 0);
    });
}

#[test]
fn loom_caller_pins_second_stripe_join_races_eviction_drain() {
    stripe_join_races_eviction_drain(1);
}

#[test]
fn loom_caller_pins_enabled_stripe_join_races_eviction_drain() {
    stripe_join_races_eviction_drain(0);
}

fn stripe_join_races_eviction_drain(join_stripe: usize) {
    loom::model(move || {
        let pins = Arc::new(CallerPins::new(2));
        pins.warm_for_test(ChunkId::new(0));
        let published = Arc::new(AtomicBool::new(true));
        let table_holds = Arc::new(LoomAtomicU32::new(2)); // 1 shared + 1 joiner ChunkPin
        let payload = Arc::new(UnsafeCell::new(77u64));

        let PromoteOutcome::AdoptedAndStriped { stripe } = pins.try_promote_or_join(
            ChunkId::new(0),
            block(1),
            0,
            |_, _| published.load(LoomOrdering::Acquire),
            |_| {},
            |_| {
                table_holds.fetch_sub(1, LoomOrdering::AcqRel);
            },
        ) else {
            panic!("initial promotion on stripe 0 must adopt");
        };
        pins.release_striped(stripe, ChunkId::new(0), |_| {
            table_holds.fetch_sub(1, LoomOrdering::AcqRel);
        });

        let e_pins = Arc::clone(&pins);
        let e_pub = Arc::clone(&published);
        let e_holds = Arc::clone(&table_holds);
        let e_payload = Arc::clone(&payload);
        let evictor = thread::spawn(move || {
            e_pub.store(false, LoomOrdering::Release);
            e_pins.drain_chunk(ChunkId::new(0), |_| {
                e_holds.fetch_sub(1, LoomOrdering::AcqRel);
            });
            if e_holds.load(LoomOrdering::Acquire) == 0 {
                e_payload.with_mut(|ptr| unsafe { *ptr = 99 });
            }
        });

        match pins.try_promote_or_join(
            ChunkId::new(0),
            block(1),
            join_stripe,
            |_, _| published.load(LoomOrdering::Acquire),
            |_| {},
            |_| {
                table_holds.fetch_sub(1, LoomOrdering::AcqRel);
            },
        ) {
            PromoteOutcome::AdoptedAndStriped { stripe } => {
                let val = payload.with(|ptr| unsafe { *ptr });
                assert_eq!(val, 77);
                pins.release_striped(stripe, ChunkId::new(0), |_| {
                    table_holds.fetch_sub(1, LoomOrdering::AcqRel);
                });
            }
            PromoteOutcome::JoinedExisting { stripe } => {
                table_holds.fetch_sub(1, LoomOrdering::AcqRel);
                let val = payload.with(|ptr| unsafe { *ptr });
                assert_eq!(val, 77);
                pins.release_striped(stripe, ChunkId::new(0), |_| {
                    table_holds.fetch_sub(1, LoomOrdering::AcqRel);
                });
            }
            PromoteOutcome::AdoptedUnstriped => unreachable!("chunk pre-warmed"),
            PromoteOutcome::Exhausted => {
                let val = payload.with(|ptr| unsafe { *ptr });
                assert_eq!(val, 77);
                table_holds.fetch_sub(1, LoomOrdering::AcqRel);
            }
        }

        evictor.join().unwrap();
        assert_eq!(table_holds.load(LoomOrdering::Acquire), 0);
        assert_eq!(pins.pinned_chunks(), 0);
    });
}

#[test]
fn loom_caller_pins_unstriped_handoff_to_striped_conserves_single_token() {
    loom::model(|| {
        let pins = Arc::new(CallerPins::new(2));
        assert_eq!(pins.limit(), 1);
        let table_holds = Arc::new(LoomAtomicU32::new(2)); // 1 ChunkPin per racing reader

        // Phase 1: two readers race on cold chunk 0 while keeping their slices alive; one must
        // adopt unstriped and the second must share its single token to promote to striped.
        let p1 = Arc::clone(&pins);
        let h1 = Arc::clone(&table_holds);
        let t1 = thread::spawn(move || {
            match p1.try_promote_or_join(
                ChunkId::new(0),
                block(1),
                0,
                |_, _| true,
                |_| {},
                |_| {
                    h1.fetch_sub(1, LoomOrdering::AcqRel);
                },
            ) {
                PromoteOutcome::AdoptedUnstriped => CallerPins::UNSTRIPED_SLICE,
                PromoteOutcome::AdoptedAndStriped { stripe } => stripe,
                PromoteOutcome::JoinedExisting { .. } | PromoteOutcome::Exhausted => {
                    panic!("two live readers on the same cold chunk must share the token");
                }
            }
        });

        let s2 = match pins.try_promote_or_join(
            ChunkId::new(0),
            block(1),
            1,
            |_, _| true,
            |_| {},
            |_| {
                table_holds.fetch_sub(1, LoomOrdering::AcqRel);
            },
        ) {
            PromoteOutcome::AdoptedUnstriped => CallerPins::UNSTRIPED_SLICE,
            PromoteOutcome::AdoptedAndStriped { stripe } => stripe,
            PromoteOutcome::JoinedExisting { .. } | PromoteOutcome::Exhausted => {
                panic!("two live readers on the same cold chunk must share the token");
            }
        };

        let s1 = t1.join().unwrap();
        assert_ne!(
            s1 == CallerPins::UNSTRIPED_SLICE,
            s2 == CallerPins::UNSTRIPED_SLICE
        );
        assert_eq!(pins.pinned_chunks(), 1);
        assert_eq!(pins.free_tokens.load(Ordering::Acquire), 0);

        // Phase 2: race releasing the unstriped slice against releasing/draining the striped
        // slice so every token handoff order (`3 -> 1 -> 0` and `3 -> 2 -> 0`) is explored.
        let p_rel = Arc::clone(&pins);
        let h_rel = Arc::clone(&table_holds);
        let rel = thread::spawn(move || {
            if s1 == CallerPins::UNSTRIPED_SLICE {
                h_rel.fetch_sub(1, LoomOrdering::AcqRel);
                unsafe { CallerPins::release_unstriped_raw(&raw const *p_rel, ChunkId::new(0)) };
            } else {
                p_rel.release_striped(s1, ChunkId::new(0), |_| {
                    h_rel.fetch_sub(1, LoomOrdering::AcqRel);
                });
            }
        });

        if s2 == CallerPins::UNSTRIPED_SLICE {
            table_holds.fetch_sub(1, LoomOrdering::AcqRel);
            unsafe { CallerPins::release_unstriped_raw(&raw const *pins, ChunkId::new(0)) };
        } else {
            pins.release_striped(s2, ChunkId::new(0), |_| {
                table_holds.fetch_sub(1, LoomOrdering::AcqRel);
            });
        }
        pins.drain_chunk(ChunkId::new(0), |_| {
            table_holds.fetch_sub(1, LoomOrdering::AcqRel);
        });

        rel.join().unwrap();
        assert_eq!(pins.pinned_chunks(), 0);
        assert_eq!(table_holds.load(LoomOrdering::Acquire), 0);
        assert_eq!(pins.free_tokens.load(Ordering::Acquire), pins.limit());
        assert_eq!(pins.ctrls[0].token_owners.load(Ordering::Acquire), 0);
    });
}

#[test]
fn loom_caller_pins_unstriped_release_races_promotion_without_leaking_token() {
    loom::model(|| {
        let pins = Arc::new(CallerPins::new(2));
        let table_holds = Arc::new(LoomAtomicU32::new(2));

        let PromoteOutcome::AdoptedUnstriped = pins.try_promote_or_join(
            ChunkId::new(0),
            block(1),
            0,
            |_, _| true,
            |_| {},
            |_| {
                table_holds.fetch_sub(1, LoomOrdering::AcqRel);
            },
        ) else {
            panic!("first acquire on cold chunk must adopt unstriped");
        };

        let p1 = Arc::clone(&pins);
        let h1 = Arc::clone(&table_holds);
        let rel = thread::spawn(move || {
            h1.fetch_sub(1, LoomOrdering::AcqRel);
            unsafe { CallerPins::release_unstriped_raw(&raw const *p1, ChunkId::new(0)) };
        });

        match pins.try_promote_or_join(
            ChunkId::new(0),
            block(1),
            1,
            |_, _| true,
            |_| {},
            |_| {
                table_holds.fetch_sub(1, LoomOrdering::AcqRel);
            },
        ) {
            PromoteOutcome::AdoptedAndStriped { stripe } => {
                pins.release_striped(stripe, ChunkId::new(0), |_| {
                    table_holds.fetch_sub(1, LoomOrdering::AcqRel);
                });
            }
            PromoteOutcome::Exhausted => {
                // Valid only when `release_unstriped_raw` cleared `UNSTRIPED_OWNER` and has not
                // yet executed `free_tokens.fetch_add(1)`.
                table_holds.fetch_sub(1, LoomOrdering::AcqRel);
            }
            PromoteOutcome::AdoptedUnstriped | PromoteOutcome::JoinedExisting { .. } => {
                panic!("warmed chunk must either promote to striped or observe token in flight");
            }
        }

        rel.join().unwrap();
        pins.drain_chunk(ChunkId::new(0), |_| {
            table_holds.fetch_sub(1, LoomOrdering::AcqRel);
        });
        assert_eq!(pins.pinned_chunks(), 0);
        assert_eq!(table_holds.load(LoomOrdering::Acquire), 0);
        assert_eq!(pins.free_tokens.load(Ordering::Acquire), pins.limit());
        assert_eq!(pins.ctrls[0].token_owners.load(Ordering::Acquire), 0);
    });
}

#[test]
fn loom_caller_pins_second_stripe_join_races_idle_reclaim() {
    loom::model(|| {
        // `chunk_count = 2` => `limit = 1`. Park chunk 0 idle on stripe 0 (`table_holds = 1`),
        // then race a stripe-1 joiner on chunk 0 (`STRIPED -> ENABLING`) against chunk 1
        // attempting `try_reclaim_idle_chunk`.
        let pins = Arc::new(CallerPins::new(2));
        pins.warm_for_test(ChunkId::new(0));
        pins.warm_for_test(ChunkId::new(1));
        let table_holds = Arc::new(LoomAtomicU32::new(1));

        let PromoteOutcome::AdoptedAndStriped { stripe: s0 } = pins.try_promote_or_join(
            ChunkId::new(0),
            block(1),
            pins.current_stripe(),
            |_, _| true,
            |_| {},
            |_| {
                table_holds.fetch_sub(1, LoomOrdering::AcqRel);
            },
        ) else {
            panic!("initial promotion must adopt");
        };
        assert_eq!(s0, 0);
        pins.release_striped(s0, ChunkId::new(0), |_| {
            table_holds.fetch_sub(1, LoomOrdering::AcqRel);
        });

        // Thread A holds a fresh `ChunkPin` on chunk 0 (`+1`) and joins stripe 1.
        table_holds.fetch_add(1, LoomOrdering::AcqRel);
        let p_join = Arc::clone(&pins);
        let h_join = Arc::clone(&table_holds);
        let joiner = thread::spawn(move || {
            assert_eq!(p_join.current_stripe(), 1);
            match p_join.try_promote_or_join(
                ChunkId::new(0),
                block(1),
                p_join.current_stripe(),
                |_, _| true,
                |_| {},
                |_| {
                    h_join.fetch_sub(1, LoomOrdering::AcqRel);
                },
            ) {
                PromoteOutcome::AdoptedAndStriped { stripe } => {
                    p_join.release_striped(stripe, ChunkId::new(0), |_| {
                        h_join.fetch_sub(1, LoomOrdering::AcqRel);
                    });
                }
                PromoteOutcome::JoinedExisting { stripe } => {
                    h_join.fetch_sub(1, LoomOrdering::AcqRel);
                    p_join.release_striped(stripe, ChunkId::new(0), |_| {
                        h_join.fetch_sub(1, LoomOrdering::AcqRel);
                    });
                }
                PromoteOutcome::Exhausted => {
                    h_join.fetch_sub(1, LoomOrdering::AcqRel);
                }
                PromoteOutcome::AdoptedUnstriped => unreachable!("chunk pre-warmed"),
            }
        });

        // Thread B holds a `ChunkPin` on chunk 1 (`+1`) and tries to reclaim idle chunk 0.
        table_holds.fetch_add(1, LoomOrdering::AcqRel);
        match pins.try_promote_or_join(
            ChunkId::new(1),
            block(2),
            pins.current_stripe(),
            |_, _| true,
            |_| {},
            |_| {
                table_holds.fetch_sub(1, LoomOrdering::AcqRel);
            },
        ) {
            PromoteOutcome::AdoptedAndStriped { stripe } => {
                pins.release_striped(stripe, ChunkId::new(1), |_| {
                    table_holds.fetch_sub(1, LoomOrdering::AcqRel);
                });
            }
            PromoteOutcome::Exhausted => {
                table_holds.fetch_sub(1, LoomOrdering::AcqRel);
            }
            PromoteOutcome::AdoptedUnstriped | PromoteOutcome::JoinedExisting { .. } => {
                unreachable!()
            }
        }

        joiner.join().unwrap();
        for id in [0u32, 1] {
            pins.drain_chunk(ChunkId::new(id), |_| {
                table_holds.fetch_sub(1, LoomOrdering::AcqRel);
            });
        }
        assert_eq!(pins.pinned_chunks(), 0);
        assert_eq!(table_holds.load(LoomOrdering::Acquire), 0);
        assert_eq!(pins.free_tokens.load(Ordering::Acquire), pins.limit());
    });
}

/// The caller owns one hold on stripe 0.
fn striped_on_first_stripe(chunk: ChunkId) -> Arc<CallerPins> {
    let pins = Arc::new(CallerPins::new(2));
    pins.warm_for_test(chunk);
    let promoted =
        pins.try_promote_or_join(chunk, block(1), 0, |_, _| true, |_| {}, |_| unreachable!());
    assert!(matches!(
        promoted,
        PromoteOutcome::AdoptedAndStriped { stripe: 0 }
    ));
    pins
}

/// The caller owns one hold on stripe 1.
fn join_second_stripe(pins: &CallerPins, chunk: ChunkId) {
    let joined = pins.try_promote_or_join(
        chunk,
        block(1),
        1,
        |_, _| true,
        |_| unreachable!(),
        |_| unreachable!(),
    );
    assert!(matches!(
        joined,
        PromoteOutcome::JoinedExisting { stripe: 1 }
    ));
}

#[test]
fn loom_caller_pins_two_joiners_open_the_same_stripe() {
    loom::model(|| {
        let chunk = ChunkId::new(0);
        let pins = striped_on_first_stripe(chunk);
        let other = {
            let pins = Arc::clone(&pins);
            thread::spawn(move || join_second_stripe(&pins, chunk))
        };
        join_second_stripe(&pins, chunk);
        other.join().unwrap();

        for stripe in [0, 1, 1] {
            pins.release_striped(stripe, chunk, |_| unreachable!());
        }
        assert_eq!(pins.pinned_chunks(), 0);
        pins.drain_chunk(chunk, |_| {});
        assert_eq!(pins.free_tokens.load(Ordering::Acquire), pins.limit());
    });
}

#[test]
fn loom_caller_pins_scan_counts_a_handoff_to_a_newly_enabled_stripe() {
    loom::model(|| {
        let chunk = ChunkId::new(0);
        let pins = striped_on_first_stripe(chunk);
        let reader = {
            let pins = Arc::clone(&pins);
            thread::spawn(move || {
                // The reader takes the new stripe before it releases the old one.
                let fast = pins.try_acquire_striped_on(
                    1,
                    chunk,
                    block(1),
                    |_, _| true,
                    |_| unreachable!(),
                );
                match fast {
                    Some(new) => {
                        pins.release_striped(0, chunk, |_| unreachable!());
                        new
                    }
                    None => 0,
                }
            })
        };
        let scan = {
            let pins = Arc::clone(&pins);
            thread::spawn(move || assert_eq!(pins.pinned_chunks(), 1))
        };
        join_second_stripe(&pins, chunk);
        scan.join().unwrap();

        for stripe in [reader.join().unwrap(), 1] {
            pins.release_striped(stripe, chunk, |_| unreachable!());
        }
        assert_eq!(pins.pinned_chunks(), 0);
        pins.drain_chunk(chunk, |_| {});
        assert_eq!(pins.free_tokens.load(Ordering::Acquire), pins.limit());
    });
}
