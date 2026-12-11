//! Install two related keys in one publication, and retain the earlier view.
use shalewrit::{Database, Mutation, Options, Result};

fn main() -> Result<()> {
    let path = std::env::args_os()
        .nth(1)
        .expect("supply a new catalog directory");
    if std::path::Path::new(&path).exists() {
        return Err(shalewrit::Error::Invalid(
            "example requires a fresh directory",
        ));
    }
    let mut db = Database::open(path, Options::default())?;
    let before = db.snapshot()?;
    let receipt = db.write_batch_at(
        0,
        &[
            Mutation::Put(b"catalog/current", b"v1"),
            Mutation::Put(b"catalog/v1", b"ready"),
        ],
    )?;
    assert_eq!(before.get(b"catalog/current")?, None);
    assert_eq!(db.get(b"catalog/v1")?.as_deref(), Some(b"ready".as_slice()));
    println!("catalog revision v1 at sequence {}", receipt.last_sequence);
    Ok(())
}
