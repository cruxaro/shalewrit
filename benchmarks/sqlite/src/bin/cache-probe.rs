//! Isolated allocation probe for repeat reads on one freshly compacted Shalewrit run.
use shalewrit::{Database, Durability, Options};
use std::alloc::{GlobalAlloc, Layout, System};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::time::Instant;

struct MeasuredAllocator;
static CALLS: AtomicU64 = AtomicU64::new(0);
static BYTES: AtomicU64 = AtomicU64::new(0);

fn allocation(size: usize) {
    CALLS.fetch_add(1, Relaxed);
    BYTES.fetch_add(size as u64, Relaxed);
}

// Forward all pointers and original layouts unchanged to the standard allocator.
unsafe impl GlobalAlloc for MeasuredAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        allocation(layout.size());
        unsafe { System.alloc(layout) }
    }
    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe {
            System.dealloc(ptr, layout);
        }
    }
    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, size: usize) -> *mut u8 {
        allocation(size);
        unsafe { System.realloc(ptr, layout, size) }
    }
    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        allocation(layout.size());
        unsafe { System.alloc_zeroed(layout) }
    }
}
#[global_allocator]
static ALLOCATOR: MeasuredAllocator = MeasuredAllocator;

fn probe(db: &Database, queries: u64, range: bool) -> (u128, u64, u64) {
    let calls = CALLS.load(Relaxed);
    let bytes = BYTES.load(Relaxed);
    let start = Instant::now();
    for i in 0..queries {
        let id = (i * 17) % 64;
        if range {
            let rows = db
                .scan(&id.to_be_bytes(), Some(&(id + 16).to_be_bytes()), 16)
                .unwrap();
            assert_eq!(rows.len(), 16);
            for (offset, (k, v)) in rows.iter().enumerate() {
                let expected = id + offset as u64;
                assert_eq!(k.as_slice(), expected.to_be_bytes());
                assert_eq!(v.as_slice(), [expected as u8; 256]);
            }
        } else {
            let value = db.get(&id.to_be_bytes()).unwrap().unwrap();
            assert_eq!(value.as_slice(), [id as u8; 256]);
        }
    }
    (
        start.elapsed().as_nanos(),
        CALLS.load(Relaxed) - calls,
        BYTES.load(Relaxed) - bytes,
    )
}
fn main() {
    let dir = PathBuf::from(
        std::env::args_os()
            .nth(1)
            .expect("provide a new fixture directory"),
    );
    std::fs::create_dir(&dir).expect("fixture directory must be new");
    let mut seed = Database::open(
        &dir,
        Options {
            durability: Durability::Buffered,
            ..Options::default()
        },
    )
    .unwrap();
    for i in 0u64..2048 {
        seed.put(&i.to_be_bytes(), &[i as u8; 256]).unwrap();
    }
    seed.compact().unwrap();
    drop(seed);
    println!(
        "trial\tcache_blocks\tphase\tqueries\telapsed_ns\tallocation_calls\trequested_bytes\tcached_blocks"
    );
    for trial in 1..=5 {
        let order = if trial % 2 == 1 { [0, 32] } else { [32, 0] };
        for capacity in order {
            let db = Database::open(
                &dir,
                Options {
                    cache_blocks: capacity,
                    ..Options::default()
                },
            )
            .unwrap();
            probe(&db, 64, false);
            probe(&db, 16, true);
            for (name, n, range) in [("point", 512, false), ("range16", 64, true)] {
                let (elapsed, calls, bytes) = probe(&db, n, range);
                let blocks = db.inspect().unwrap().cached_blocks;
                println!("{trial}\t{capacity}\t{name}\t{n}\t{elapsed}\t{calls}\t{bytes}\t{blocks}");
            }
        }
    }
}
