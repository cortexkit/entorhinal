use std::num::TryFromIntError;

use rusqlite::{Error, Result, Row};

// SQLite INTEGER is signed. Keep unsigned domain values but check both
// directions at the database boundary so they cannot wrap or be truncated.
pub(crate) fn to_i64<T>(value: T) -> Result<i64>
where
    i64: TryFrom<T, Error = TryFromIntError>,
{
    i64::try_from(value).map_err(|error| Error::ToSqlConversionFailure(Box::new(error)))
}

fn from_i64<T: TryFrom<i64>>(index: usize, value: i64) -> Result<T> {
    T::try_from(value).map_err(|_| Error::IntegralValueOutOfRange(index, value))
}

pub(crate) fn unsigned<T: TryFrom<i64>>(row: &Row<'_>, index: usize) -> Result<T> {
    from_i64(index, row.get(index)?)
}

pub(crate) fn optional_unsigned<T: TryFrom<i64>>(row: &Row<'_>, index: usize) -> Result<Option<T>> {
    row.get::<_, Option<i64>>(index)?
        .map(|value| from_i64(index, value))
        .transpose()
}
