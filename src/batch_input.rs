//! Bounded operator input for the CLI batch command.
use shalewrit::{Error, MAX_BATCH_BYTES, MAX_BATCH_OPS, MAX_KEY, MAX_VALUE, Mutation};
use std::ffi::OsStr;
use std::fs::{self, File};
use std::io::Read;

pub struct Item(Vec<u8>, Option<Vec<u8>>);

impl Item {
    pub fn mutation(&self) -> Mutation<'_> {
        match &self.1 {
            Some(value) => Mutation::Put(&self.0, value),
            None => Mutation::Delete(&self.0),
        }
    }
}

fn decode(value: &str, max: usize) -> Result<Vec<u8>, Error> {
    if value.len() > max * 2
        || !value.len().is_multiple_of(2)
        || !value.bytes().all(|b| b.is_ascii_hexdigit())
    {
        return Err(Error::Invalid("invalid hex bytes in batch"));
    }
    value
        .as_bytes()
        .as_chunks::<2>()
        .0
        .iter()
        .map(|p| {
            let text = std::str::from_utf8(p).map_err(|_| Error::Invalid("invalid batch text"))?;
            u8::from_str_radix(text, 16).map_err(|_| Error::Invalid("invalid hex bytes"))
        })
        .collect()
}

pub fn load(path: &OsStr) -> Result<Vec<Item>, Error> {
    const LIMIT: usize = MAX_BATCH_BYTES * 2 + MAX_BATCH_OPS * 10;
    let meta = fs::symlink_metadata(path)?;
    if !meta.is_file() || meta.len() > LIMIT as u64 {
        return Err(Error::Invalid("expected a bounded regular batch file"));
    }
    let mut text = String::new();
    File::open(path)?
        .take((LIMIT + 1) as u64)
        .read_to_string(&mut text)?;
    if text.len() > LIMIT {
        return Err(Error::Limit("batch file exceeds input limit"));
    }
    let mut items = Vec::new();
    let mut bytes = 0;
    for line in text.lines() {
        if items.len() >= MAX_BATCH_OPS {
            return Err(Error::Limit("batch exceeds 1024 operations"));
        }
        let mut parts = line.split('\t');
        let op = parts.next();
        let key = decode(
            parts.next().ok_or(Error::Invalid("missing batch key"))?,
            MAX_KEY,
        )?;
        if key.is_empty() {
            return Err(Error::Invalid("empty batch key"));
        }
        let value = match (op, parts.next(), parts.next()) {
            (Some("put"), Some(v), None) => Some(decode(v, MAX_VALUE)?),
            (Some("delete"), None, None) => None,
            _ => {
                return Err(Error::Invalid(
                    "expected tab-separated put KEY VALUE or delete KEY",
                ));
            }
        };
        bytes += 7 + key.len() + value.as_ref().map_or(0, Vec::len);
        if bytes > MAX_BATCH_BYTES {
            return Err(Error::Limit("batch exceeds one MiB"));
        }
        items.push(Item(key, value));
    }
    if items.is_empty() {
        return Err(Error::Invalid("batch file is empty"));
    }
    Ok(items)
}
