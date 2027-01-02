use super::*;

const OLD_COMPUTER: &str = "Back room Mac";

struct Group {
    old_member: AtomicBool,
}

#[async_trait]
impl SharedLog for Group {
    fn mail_members(&self, _: u64) -> Option<Vec<(String, u64)>> {
        Some(vec![(BOX.into(), 0), (REMOTE_BOX.into(), 0)])
    }

    async fn catch_up(&self, _: Instant) -> Result<(), HandlerError> {
        Ok(())
    }

    async fn applied(&self, _: Instant) -> Result<u64, HandlerError> {
        Ok(0)
    }

    async fn require_capability_for_write(&self, op: &str, _: Instant) -> Result<(), HandlerError> {
        if op == "mail.end_all" && self.old_member.load(Ordering::Acquire) {
            return Err(crate::mail_assignments::end_all::computer_too_old(
                REMOTE_BOX,
                OLD_COMPUTER,
            ));
        }
        Ok(())
    }

    async fn start_installed_tail(
        &self,
        _: Instant,
    ) -> Result<tokio::task::JoinHandle<()>, HandlerError> {
        unreachable!()
    }

    async fn append_local(
        &self,
        _: &str,
        _: &str,
        _: u64,
        _: Value,
        _: Option<&HubContinuation>,
        _: LocalReplan,
        _: Instant,
    ) -> Result<Vec<u8>, HandlerError> {
        panic!("a computer unable to follow the new entry must block the write")
    }
}

fn set_group(f: &Fixture) -> Arc<Group> {
    super::super::offline::shared(f, true);
    let group = Arc::new(Group {
        old_member: AtomicBool::new(false),
    });
    *f.handler.hub_shared_log.lock().unwrap() = Some(group.clone());
    group
}

fn assert_too_old(value: &Value) {
    assert_eq!(value["error"]["code"], "too_old", "{value}");
    assert_eq!(
        value["error"]["message"],
        "Update CortexKit on \"Back room Mac\" first. Its version can't take this change yet."
    );
    assert_eq!(
        value["error"]["detail"],
        json!({"computer_id":REMOTE_BOX,"computer_name":OLD_COMPUTER})
    );
}

#[tokio::test]
async fn mail_end_all_checks_older_members_again_before_commit() {
    for lift in [false, true] {
        let f = Fixture::new("mail-end-all-old-member");
        add(&f, 1, MailSource::Gmail, true);
        let group = set_group(&f);
        let review = f.prepare(OPERATOR_APP, AGENT, end_all(lift)).await;
        group.old_member.store(true, Ordering::Release);
        let refused = f
            .request(OPERATOR_APP, COMMIT, commit(&review, "end-old-member"))
            .await;
        assert_too_old(&refused);
        assert!(f.prompt.calls.lock().unwrap().is_empty());
        assert_eq!(
            f.store()
                .mail_assignments_for_agent(AGENT)
                .unwrap()
                .assignments
                .len(),
            1
        );
    }
}

pub(in super::super) async fn record_end_all(records: &mut BTreeMap<&'static str, Value>) {
    for (lift, names) in [
        (
            false,
            [
                "prepare-end-all.json",
                "commit-end-all.json",
                "commit-end-all-stale.json",
                "prepare-end-all-too-old.json",
                "phone-end-all.json",
            ],
        ),
        (
            true,
            [
                "prepare-end-all-and-lift.json",
                "commit-end-all-and-lift.json",
                "commit-end-all-and-lift-stale.json",
                "prepare-end-all-and-lift-too-old.json",
                "phone-end-all-and-lift.json",
            ],
        ),
    ] {
        let [prepared, done, stale, too_old, phone] = names;
        let params = json!({"agent_id":AGENT,"change":end_all(lift)});
        let f = Fixture::new("mail-end-all-vectors");
        add(&f, 1, MailSource::Gmail, false);
        let old = f.ok(OPERATOR_APP, PREPARE, params.clone()).await;
        add(&f, 2, MailSource::AppleMail, true);
        let refused = record(
            &f,
            records,
            stale,
            OPERATOR_APP,
            COMMIT,
            commit(&old, "end-stale"),
        )
        .await;
        assert_eq!(refused["error"]["code"], "changed_since_review");
        let review = record(&f, records, prepared, OPERATOR_APP, PREPARE, params.clone()).await;
        let result = record(
            &f,
            records,
            done,
            OPERATOR_APP,
            COMMIT,
            commit(&review, "end-done"),
        )
        .await;
        assert_eq!(result["status"], "done");

        let old = Fixture::new("mail-end-all-old-vectors");
        add(&old, 1, MailSource::Gmail, true);
        set_group(&old).old_member.store(true, Ordering::Release);
        assert_too_old(
            &record(
                &old,
                records,
                too_old,
                OPERATOR_APP,
                PREPARE,
                params.clone(),
            )
            .await,
        );

        let f = Fixture::new("mail-end-all-phone-vectors");
        add(&f, 1, MailSource::Gmail, false);
        add(&f, 2, MailSource::AppleMail, true);
        const PHONE_ID: &str = "11111111111111111111111111111111";
        super::super::phone::bind(
            &f,
            PHONE,
            Some(super::super::phone::paired_phone(PHONE_ID)),
            "paired",
        )
        .await;
        let review = f.ok(PHONE, PREPARE, params).await;
        let request = commit(&review, "phone-end-all");
        let reply = f.request(PHONE, COMMIT, request.clone()).await;
        assert_eq!(reply["result"]["status"], "done");
        let words = f.prompt.words.lock().unwrap().clone();
        let calls = f.prompt.calls.lock().unwrap();
        assert_eq!(calls.len(), usize::from(lift));
        let question = calls
            .first()
            .map(|(_, summary)| json!({"summary":summary,"words":words}));
        if lift {
            assert_eq!(words.as_ref().unwrap()["code"], "ask_mail_end_all_and_lift");
        }
        records.insert(
            phone,
            json!({"caller":"reserved:callosum","device":PHONE_ID,
            "request":{"method":COMMIT,"params":request},"reply":reply,"question":question}),
        );
    }
}
