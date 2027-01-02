use super::*;

impl RemoteHarness {
    pub(super) async fn verify_batch(
        file: &RemoteFile,
        content: RemoteContent,
        probe: Range<u64>,
        intent: Option<ReadIntent>,
    ) {
        let size = content.size();
        let last = size.saturating_sub(7)..u64::MAX;
        let first = 0..17;
        let past = size..u64::MAX;
        let reversed = 9..size.min(8);
        let middle = size.min(BLOCK_SIZE / 2).saturating_sub(1);
        for ranges in [
            vec![],
            vec![last.clone(), first.clone(), middle..middle + 2, 1..9, last],
            vec![first.clone(), probe, first.clone()],
            vec![first.clone(), past],
            vec![first.clone(), reversed],
            vec![first, u64::MAX..u64::MAX],
        ] {
            let expected: Option<Vec<_>> = ranges
                .iter()
                .map(|r| ByteRange::Bounded(r.clone()).resolve(size))
                .collect();
            let result = file.read_ranges(&ranges, intent).await;
            if let Some(expected) = expected {
                let parts = result.unwrap();
                assert_eq!(parts.len(), ranges.len());
                for (bytes, range) in parts.iter().zip(expected) {
                    PageAlignment::assert_offset(bytes, range.start, "RemoteFile::read_ranges");
                    assert_eq!(bytes.as_ref(), content.bytes(range));
                }
            } else {
                assert!(matches!(
                    result.unwrap_err().downcast_ref::<t4::Error>(),
                    Some(t4::Error::RangeOutOfBounds)
                ));
            }
        }
    }

    pub(super) fn batch_probe(
        op: &RemoteOp,
        step: usize,
    ) -> (usize, Range<u64>, Option<ReadIntent>) {
        // Probe the same live handles after mutations and role changes.
        match op {
            RemoteOp::Read {
                request, intent, ..
            } => (request.handle, request.range.clone(), *intent),
            RemoteOp::Invalidate { handle, .. } => (*handle, 0..1, None),
            RemoteOp::AdmitCommitted { target, .. } => {
                let slot = match *target {
                    AdmitTarget::SameSize { slot }
                    | AdmitTarget::ReadmitTag { slot }
                    | AdmitTarget::VersionV3Alpha { slot }
                    | AdmitTarget::Resized { slot, .. } => slot,
                    AdmitTarget::VersionV3Beta => 4,
                };
                (slot, 0..1, Some(ReadIntent::Warm))
            }
            _ => (step % 4, 0..1, None),
        }
    }
}

#[derive(Clone, Debug)]
pub(super) struct BatchRead {
    pub(super) actor: usize,
    pub(super) handle: usize,
    intent: Option<ReadIntent>,
    cancel_after: Option<u8>,
}

impl RemoteScenario {
    pub(super) fn add_batches(&mut self, u: &mut Unstructured<'_>) -> arbitrary::Result<()> {
        // Keep the original script intact. Probe a cold key before any incidental warmup.
        let client = usize::from(self.shared);
        let handle = (0..self.handles.len())
            .filter(|&i| self.handles[i].is_cacheable())
            .max_by_key(|&i| self.handles[i].content.size())
            .unwrap();
        let batch = |actor, handle, intent, cancel_after| {
            RemoteOp::ReadRanges(BatchRead {
                actor,
                handle,
                intent,
                cancel_after,
            })
        };
        self.ops
            .insert(0, batch(client, handle, Self::arbitrary_intent(u)?, None));
        let at = u.int_in_range(1..=self.ops.len())?;
        self.ops.insert(
            at,
            batch(
                usize::from(self.shared && u.arbitrary()?),
                u.choose_index(self.handles.len())?,
                Self::arbitrary_intent(u)?,
                Some(u.int_in_range(1..=4)?),
            ),
        );
        #[cfg(unix)]
        if let Some(at) = self
            .ops
            .iter()
            .position(|op| matches!(op, RemoteOp::ShutdownOwnerAndTakeover))
        {
            self.ops
                .insert(at, batch(client, handle, Some(ReadIntent::Warm), None));
        }
        Ok(())
    }
}

impl BatchRead {
    pub(super) async fn run(
        &self,
        actor: &RemoteActor,
        scenario: &RemoteScenario,
        spec: &RemoteHandleSpec,
        held: &mut HeldSlices,
        logged: &mut LoggedVersions,
    ) {
        let (file, content) = &actor.files[self.handle];
        let size = content.size();
        // A warm batch can pin both ends of a file even with a nonzero copy threshold.
        let width = match self.intent {
            Some(ReadIntent::Warm) => 64 << 10,
            Some(ReadIntent::Bypass) => (size / 3).max(1),
            _ => 1,
        };
        let last = size.saturating_sub(width);
        let spans = [last..u64::MAX, 0..width, last..u64::MAX];
        let small = scenario.bypass_below > 0
            && (size < scenario.bypass_below || last >= 2 * t4_models::PAGE_SIZE);
        let bypass = self.cancel_after.is_none()
            && size > 0
            && matches!(scenario.policy, RemotePolicyMode::Clock)
            && (self.intent == Some(ReadIntent::Bypass)
                || (small && self.intent != Some(ReadIntent::Warm)))
            && !(scenario.log_can_readopt() && logged.names(spec))
            && actor.known(file).await.is_none();
        let previous = if bypass {
            Some(actor.known_sizes().await)
        } else {
            None
        };
        let read = file.read_ranges(&spans, self.intent);
        let answer = match self.cancel_after {
            Some(polls) => RemoteHarness::poll_before_cancel(read, polls),
            None => Some(read.await),
        };
        if let Some(previous) = previous {
            assert_eq!(
                actor.known_sizes().await,
                previous,
                "cold sparse bypass changed the path table"
            );
        } else if size != 0 {
            logged.add(spec);
        }
        let Some(answer) = answer else { return };
        if size == 0 {
            assert!(matches!(
                answer.unwrap_err().downcast_ref::<t4::Error>(),
                Some(t4::Error::RangeOutOfBounds)
            ));
            return;
        }
        let parts = answer.unwrap();
        assert_eq!(parts.len(), spans.len());
        for (part, span) in parts.into_iter().zip(spans) {
            let slice = RemoteHarness::verify_read_outcome(
                Ok(part),
                ByteRange::Bounded(span.clone()).resolve(size),
                content,
                &span,
                "batch read",
            )
            .unwrap();
            held.keep(slice, scenario.zero_copy_min_bytes, true);
        }
    }
}
