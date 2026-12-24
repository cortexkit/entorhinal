//! Shared review selection checks and operator confirmation for target installs.
use super::{
    agent_ops::{ConfirmationGuard, OperatorConfirmError},
    HandlerError, ProjectsHandler, RouteKey,
};
pub(super) use entorhinal_core::catalog_agent::{APP_INSTALL, TRUST_PUBLISHER};
use entorhinal_core::{
    agent::consent::{ConsentRequest, RequestIdentity, RequestState},
    catalog_agent::{CatalogReview, CatalogReviewApproval, PreparedPlan},
};
use serde::Deserialize;
use serde_json::Value;
use std::time::Duration;
use tokio::time::{timeout_at, Instant};

// Deliberately absent from the daemon's trusted-app confirmation bypass list.
pub(super) const APPROVE_REVIEW_WITH_PICKS: &str = "catalog.app_install_review_presence";

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Approve {
    pub review_digest: String,
    #[serde(default)]
    selections: Option<Value>,
}

pub(super) fn review_changed(review: &CatalogReview) -> HandlerError {
    HandlerError {
        code: "review_changed".into(),
        message: "the install review changed".into(),
        detail: Some(review.reply()),
    }
}

impl Approve {
    pub(super) fn for_review(
        self,
        review: &CatalogReview,
        previously_shown: Option<&CatalogReview>,
        detail: &PreparedPlan,
    ) -> Result<CatalogReviewApproval, HandlerError> {
        if previously_shown.is_none_or(|shown| shown.digest != review.digest)
            || self.review_digest != review.digest
        {
            return Err(review_changed(review));
        }
        let approval = CatalogReviewApproval {
            id: review.id.clone(),
            digest: self.review_digest,
            selections: self.selections,
            grant_containers: vec![],
        };
        approval.check_selections(detail)?;
        Ok(approval)
    }
}

impl ProjectsHandler {
    pub(super) async fn confirm_catalog_install(
        &self,
        key: RouteKey,
        received: Instant,
        summary: &str,
        operation: &str,
    ) -> Result<ConfirmationGuard, HandlerError> {
        let mut guard = ConfirmationGuard::take(&self.confirmation_slot, key)?;
        if !self.route_admissions().contains_key(&key) {
            return Err(OperatorConfirmError::Declined.into());
        }
        let confirmation_deadline = received + Duration::from_secs(270);
        tokio::select! {
            biased;
            _ = guard.cancelled.wait_for(|closed| *closed) => return Err(OperatorConfirmError::Declined.into()),
            result = timeout_at(confirmation_deadline, self.operator_confirmer.confirm_operation(summary, key, operation)) => {
                result.map_err(|_| OperatorConfirmError::Declined)??;
            }
        }
        if *guard.cancelled.borrow() || Instant::now() >= confirmation_deadline {
            return Err(OperatorConfirmError::Declined.into());
        }
        Ok(guard)
    }
}

pub(super) fn operator_request(
    identity: RequestIdentity,
    args_digest: String,
    now: i64,
) -> ConsentRequest {
    ConsentRequest {
        identity,
        args_digest,
        scope_ref: String::new(),
        scope_epoch: 0,
        created_at_ms: now,
        elicitation_id: None,
        settlement: None,
        state: RequestState::Awaiting,
        outcome: None,
    }
}
