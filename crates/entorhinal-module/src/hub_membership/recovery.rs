use super::*;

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

    fn signed(&self, envelope: &UnverifiedRecord, applied: u64) -> bool {
        // Recovery uses the episode pinned by the start, not a newer episode
        // or a fleet key needed only for a sealed body.
        self.kv_key(envelope, applied, Sight::FirstOrAfterGap)
            .ok()
            .flatten()
            .is_some_and(|key| envelope.signed_by(&key))
    }
}
