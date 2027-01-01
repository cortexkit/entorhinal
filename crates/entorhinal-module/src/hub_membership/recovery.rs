use super::*;

const RECOVERY_SCAN_BATCH: u64 = 128;

#[derive(Default)]
struct Prefix {
    through: u64,
    tip: Vec<u8>,
    candidates: BTreeMap<u64, Candidate>,
}

impl Prefix {
    async fn extend<F>(
        &mut self,
        head: u64,
        first: &[u8],
        limit: u64,
        mut fetch: impl FnMut(u64) -> F,
    ) -> Result<bool, HandlerError>
    where
        F: std::future::Future<Output = Result<Option<Vec<u8>>, HandlerError>>,
    {
        if self.through > head
            || (self.through != 0 && fetch(self.through).await?.as_deref() != Some(&self.tip))
        {
            *self = Self::default();
        }
        for sequence in self.through + 1..=head.min(self.through + limit) {
            let bytes = fetch(sequence)
                .await?
                .ok_or_else(crate::hub_recovery::hub_not_ready)?;
            if sequence == 1 && bytes != first {
                return Err(crate::hub_recovery::hub_not_ready());
            }
            if let Some(candidate) = Candidate::parse(&bytes) {
                self.candidates.insert(sequence, candidate);
            }
            self.through = sequence;
            self.tip = bytes;
        }
        Ok(self.through == head)
    }
}

pub(crate) struct RecoveryHistory<T> {
    scope: Option<(String, String)>,
    prefix: Prefix,
    proof: Option<(Membership<T>, u64, Vec<u8>)>,
}

impl<T> Default for RecoveryHistory<T> {
    fn default() -> Self {
        Self {
            scope: None,
            prefix: Prefix::default(),
            proof: None,
        }
    }
}

impl<T> RecoveryHistory<T> {
    pub(crate) fn select(&mut self, hub: &str, fleet: &str) {
        if self.scope.as_ref().map(|(h, f)| (h.as_str(), f.as_str())) != Some((hub, fleet)) {
            *self = Self {
                scope: Some((hub.into(), fleet.into())),
                ..Self::default()
            };
        }
    }

    pub(crate) fn position(&self) -> u64 {
        self.prefix.through
    }

    pub(crate) fn proof(&self) -> Option<(&Membership<T>, u64)> {
        self.proof.as_ref().map(|(proof, head, _)| (proof, *head))
    }
}

impl<T: Transport + Send + Sync> Membership<T> {
    /// Do not seed this view from the installed membership scan: its suffix can
    /// belong to the lost history. Recovery may read the surviving history but
    /// must not write it into the ordinary tail's proof cache.
    pub(crate) async fn recovery_view(
        &self,
        history: &mut RecoveryHistory<T>,
        transport: Arc<T>,
        fleet: &str,
        first: &[u8],
        deadline: Instant,
    ) -> Result<(), HandlerError> {
        let head = transport.log_head(deadline).await?;
        if head == 0 {
            return Err(crate::hub_recovery::hub_not_ready());
        }
        let cached = history.proof.take();
        if !history
            .prefix
            .extend(head, first, RECOVERY_SCAN_BATCH, |sequence| {
                transport.log_entry(sequence, deadline)
            })
            .await?
        {
            return Ok(());
        }
        if cached
            .as_ref()
            .is_some_and(|(_, position, tip)| *position == head && *tip == history.prefix.tip)
        {
            history.proof = cached;
            return Ok(());
        }
        let current = self.source.read(deadline).await?;
        let anchors = self
            .sql
            .run(deadline, "hub_recovery_anchors", |store| {
                Ok(store.hub_anchors()?)
            })
            .await?;
        let (proof, _) = resolve(
            &history.prefix.candidates,
            &anchors,
            &current,
            head,
            &Direct {
                own_box: self.own_box(),
                fleet_id: Some(fleet),
                roster: &current,
            },
        )?;
        if transport.log_head(deadline).await? != head
            || transport.log_entry(head, deadline).await?.as_deref() != Some(&history.prefix.tip)
        {
            return Err(crate::hub_recovery::hub_not_ready());
        }
        let view = Self::new(
            transport,
            self.sql.clone(),
            AnchorSource {
                peers: self.source.peers.clone(),
                own_box: self.source.own_box.clone(),
                signer: self.source.signer.clone(),
            },
        );
        *view.view.write().unwrap() = View {
            proof,
            current,
            through: Some(head),
        };
        history.proof = Some((view, head, history.prefix.tip.clone()));
        Ok(())
    }
}

impl<T: Transport + Send + Sync> crate::hub_recovery::Proof for Membership<T> {
    fn own_signing_ep(&self, applied: u64) -> Option<u64> {
        self.can_write(applied)
    }

    fn ready(&self, applied: u64) -> bool {
        self.through().is_some_and(|through| through >= applied)
    }

    fn episode_at(&self, box_id: &str, position: u64) -> Option<u64> {
        let view = self.view.read().unwrap();
        if view.through? < position {
            return None;
        }
        let proof = &view.proof;
        let state = proof.timeline.before(box_id, position + 1);
        if state.closed.is_some() {
            return None;
        }
        let episode = (box_id.to_owned(), state.episode);
        // An implicit episode zero in the timeline is not itself membership.
        (state.admission_request.is_some()
            || proof.anchors.contains_key(&episode)
            || proof
                .published
                .get(&episode)
                .is_some_and(|first| *first <= position)
            || proof.vouched_members(position).contains(&episode))
        .then_some(state.episode)
    }

    fn first_admitted(&self, box_id: &str, start: u64, applied: u64) -> Option<u64> {
        if start >= applied {
            return None;
        }
        let view = self.view.read().unwrap();
        if view.through? < applied {
            return None;
        }
        view.proof
            .timeline
            .boxes
            .get(box_id)?
            .range((start + 1)..=applied)
            .find_map(|(_, state)| {
                (state.closed.is_none() && state.admission_request.is_some())
                    .then_some(state.episode)
            })
    }

    fn closed_at(&self, box_id: &str, episode: u64, applied: u64) -> Option<u64> {
        self.view
            .read()
            .unwrap()
            .proof
            .timeline
            .closed_at(&(box_id.to_owned(), episode))
            .filter(|n| *n <= applied)
    }

    fn signed(&self, envelope: &UnverifiedRecord, applied: u64) -> Result<(), HandlerError> {
        // Recovery uses the episode pinned by the start, not a newer episode
        // or a fleet key needed only for a sealed body.
        let key = self
            .kv_key(envelope, applied, Sight::FirstOrAfterGap)?
            .ok_or_else(crate::hub_recovery::writer_unknown)?;
        if envelope.signed_by(&key) {
            Ok(())
        } else {
            Err(HandlerError::new(
                "signature_invalid",
                "The permission recovery signature does not match the author",
            ))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn hub_recovery_history_resumes_by_comparing_one_entry_and_fetching_only_the_suffix() {
        let mut prefix = Prefix::default();
        let mut fetched = Vec::new();
        let mut entry = |sequence| {
            fetched.push(sequence);
            std::future::ready(Ok(Some(vec![sequence as u8])))
        };
        assert!(!prefix.extend(5, &[1], 3, &mut entry).await.unwrap());
        assert!(prefix.extend(5, &[1], 3, &mut entry).await.unwrap());
        assert_eq!(fetched, [1, 2, 3, 3, 4, 5]);

        fetched.clear();
        assert!(prefix
            .extend(5, &[1], 3, |sequence| {
                fetched.push(sequence);
                std::future::ready(Ok(Some(vec![sequence as u8])))
            })
            .await
            .unwrap());
        assert_eq!(fetched, [5]);

        fetched.clear();
        assert!(prefix
            .extend(5, &[1], 5, |sequence| {
                fetched.push(sequence);
                let value = if sequence == 5 { 9 } else { sequence as u8 };
                std::future::ready(Ok(Some(vec![value])))
            })
            .await
            .unwrap());
        assert_eq!(fetched, [5, 1, 2, 3, 4, 5]);
    }
}
