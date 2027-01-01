use super::*;

impl<T: Transport + Send + Sync> Membership<T> {
    /// Do not seed this view from the installed membership scan: its suffix can
    /// belong to the lost history. Recovery may read the surviving history but
    /// must not write it into the ordinary tail's proof cache.
    pub(crate) async fn recovery_view(
        &self,
        transport: Arc<T>,
        fleet: &str,
        first: &[u8],
        deadline: Instant,
    ) -> Result<(Self, u64), HandlerError> {
        let head = transport.log_head(deadline).await?;
        if head == 0 {
            return Err(crate::hub_recovery::hub_not_ready());
        }
        let current = self.source.read(deadline).await?;
        let anchors = self
            .sql
            .run(deadline, "hub_recovery_anchors", |store| {
                Ok(store.hub_anchors()?)
            })
            .await?;
        let mut candidates = BTreeMap::new();
        let mut tip = Vec::new();
        for sequence in 1..=head {
            let bytes = transport
                .log_entry(sequence, deadline)
                .await?
                .ok_or_else(crate::hub_recovery::hub_not_ready)?;
            if sequence == 1 && bytes != first {
                return Err(crate::hub_recovery::hub_not_ready());
            }
            if let Some(candidate) = Candidate::parse(&bytes) {
                candidates.insert(sequence, candidate);
            }
            if sequence == head {
                tip = bytes;
            }
        }
        let (proof, _) = resolve(
            &candidates,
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
            || transport.log_entry(head, deadline).await?.as_deref() != Some(&tip)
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
        Ok((view, head))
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
