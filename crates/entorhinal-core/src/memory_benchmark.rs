use rusqlite::{ffi, Connection};

use crate::{RegistryError, RegistryStore};

#[allow(unsafe_code)]
pub(crate) fn sqlite_memory(conn: &Connection) -> rusqlite::Result<[i32; 3]> {
    let mut usage = [0; 3];
    for (out, metric) in usage.iter_mut().zip([
        ffi::SQLITE_DBSTATUS_CACHE_USED,
        ffi::SQLITE_DBSTATUS_SCHEMA_USED,
        ffi::SQLITE_DBSTATUS_STMT_USED,
    ]) {
        // The store owns exclusive access to this handle during the call;
        // both result pointers remain valid and SQLite does not retain them.
        let mut highwater = 0;
        let rc = unsafe { ffi::sqlite3_db_status(conn.handle(), metric, out, &mut highwater, 0) };
        if rc != ffi::SQLITE_OK {
            return Err(rusqlite::Error::SqliteFailure(ffi::Error::new(rc), None));
        }
    }
    Ok(usage)
}

impl RegistryStore {
    /// Cache, schema and statement bytes on the writer and each idle reader.
    /// The benchmark calls this after its readers have joined.
    pub fn benchmark_sqlite_memory(&self) -> Result<Vec<[i32; 3]>, RegistryError> {
        let writer = self
            .db
            .with_conn(sqlite_memory)
            .map_err(RegistryError::Store)?;
        let readers = self.reader.benchmark_readers()?;
        let mut per_connection = Vec::with_capacity(readers.len() + 1);
        per_connection.push(writer);
        per_connection.extend(readers);
        Ok(per_connection)
    }
}
