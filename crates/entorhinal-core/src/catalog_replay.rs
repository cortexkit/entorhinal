use rusqlite::Transaction;
use serde_json::Value;

type Replay = fn(&Transaction<'_>, Value) -> rusqlite::Result<()>;

pub(crate) fn for_op(op: &str) -> Option<Replay> {
    Some(match op {
        "catalog.pin" => crate::catalog_agent::replay_pin,
        crate::catalog_install_target::SET_OP => crate::catalog_install_target::replay,
        crate::catalog_use::ENTRY_OP => crate::catalog_use::apply_entry,
        crate::catalog_remove::OP => crate::catalog_remove::replay,
        crate::project_pack::SET_OP => crate::project_pack::replay,
        crate::project_pack::defaults::ENTRY_OP => crate::project_pack::defaults::replay,
        _ => return None,
    })
}
