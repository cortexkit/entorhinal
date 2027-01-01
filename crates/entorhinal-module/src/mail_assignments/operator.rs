use subc_protocol::scope::{FederatedAttributes, FederatedPeerClass};

use crate::{HandlerError, RouteAdmission};

pub(super) enum Operator<'a> {
    Desktop,
    Phone(&'a FederatedAttributes),
}

impl<'a> Operator<'a> {
    pub(super) fn from_route(admission: &'a RouteAdmission) -> Result<Self, HandlerError> {
        if admission
            .operator_app()
            .is_some_and(|app| app.app == super::OPERATOR_APP_ID)
        {
            return Ok(Self::Desktop);
        }
        if admission.flow_id.is_none() && admission.claim_scope().is_none() {
            if let Some(peer) = admission.paired_peer().filter(|peer| {
                peer.peer_class == FederatedPeerClass::Phone && peer.validate().is_ok()
            }) {
                return Ok(Self::Phone(peer));
            }
        }
        Err(super::forbidden())
    }

    pub(super) fn key(&self) -> String {
        match self {
            Self::Desktop => format!("operator_app:{}", super::OPERATOR_APP_ID),
            Self::Phone(peer) => format!("phone:{}", peer.peer_fingerprint),
        }
    }

    pub(super) fn is_phone(&self) -> bool {
        matches!(self, Self::Phone(_))
    }

    pub(super) fn device(&self) -> Option<String> {
        match self {
            Self::Desktop => None,
            Self::Phone(peer) => Some(peer.peer_fingerprint.clone()),
        }
    }
}
