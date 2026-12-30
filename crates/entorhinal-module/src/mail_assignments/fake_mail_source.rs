use std::sync::Mutex;

use async_trait::async_trait;

use super::provider_client::{decode_addresses, Addresses, MailSourceClient, Providers};
use crate::HandlerError;

pub(super) struct FakeMailSource {
    pub discovery: Mutex<Result<Providers, HandlerError>>,
    pub gmail: Mutex<Vec<u8>>,
}

#[async_trait]
impl MailSourceClient for FakeMailSource {
    async fn providers(&self) -> Result<Providers, HandlerError> {
        self.discovery.lock().unwrap().clone()
    }

    async fn source_addresses(&self, module: &str) -> Result<Addresses, HandlerError> {
        match module {
            "plexus" => decode_addresses(&self.gmail.lock().unwrap()),
            "cerebellum" => decode_addresses(br#"{"result":{"source":"apple_mail","addresses":[{"address_id":"address-1","address":"billing+uk@example.com","account_name":"Accounts","can_assign":true},{"address_id":"address-2","address":"sales@example.net","account_name":"Sales","can_assign":false,"reason":"use_gmail"}]}}"#),
            _ => Err(super::provider_client::source_unavailable()),
        }
    }
}
