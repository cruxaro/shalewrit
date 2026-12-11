use std::collections::VecDeque;
use std::fs::File;
use std::io::{Seek, SeekFrom, Write};
use std::os::unix::fs::FileExt;
use std::sync::{Arc, Mutex};

use crate::format::{self, FILE_HEADER, FRAME_HEADER, Input, MAX_ROW, Row};
use crate::{Error, MAX_KEY, Result};

const MAGIC: &[u8; 8] = b"SHALST01";
const TARGET_BLOCK: usize = 32 * 1024;
const MAX_BLOCK: usize = TARGET_BLOCK + MAX_ROW;
const BLOOM_BYTES: usize = 64 * 1024;
const MAX_BLOCKS: usize = 16_384;
const MAX_INDEX: usize = 4 + BLOOM_BYTES + MAX_BLOCKS * (16 + 2 * MAX_KEY);

struct Bloom(Box<[u8]>);

impl Bloom {
    fn positions(key: &[u8]) -> impl Iterator<Item = usize> {
        let hash = key.iter().fold(0xcbf2_9ce4_8422_2325_u64, |hash, byte| {
            (hash ^ u64::from(*byte)).wrapping_mul(0x100_0000_01b3)
        });
        let step = (hash >> 32) | 1;
        (0..5).map(move |i| hash.wrapping_add(i * step) as usize % (BLOOM_BYTES * 8))
    }

    fn insert(&mut self, key: &[u8]) {
        for bit in Self::positions(key) {
            self.0[bit / 8] |= 1 << (bit % 8);
        }
    }

    fn may_contain(&self, key: &[u8]) -> bool {
        Self::positions(key).all(|bit| self.0[bit / 8] & (1 << (bit % 8)) != 0)
    }
}

struct Block {
    offset: u64,
    size: usize,
    first: Vec<u8>,
    last: Vec<u8>,
}

struct CachedBlock {
    table_id: u64,
    index: usize,
    rows: Arc<Vec<Row>>,
}

pub(crate) struct Cache {
    limit: usize,
    blocks: Mutex<VecDeque<CachedBlock>>,
}

impl Cache {
    pub fn new(limit: usize) -> Self {
        Self {
            limit,
            blocks: Mutex::default(),
        }
    }

    fn get(&self, table_id: u64, index: usize) -> Option<Arc<Vec<Row>>> {
        let mut blocks = self.blocks.lock().unwrap();
        let hit = blocks
            .iter()
            .position(|b| b.table_id == table_id && b.index == index)?;
        let block = blocks.remove(hit).unwrap();
        let rows = Arc::clone(&block.rows);
        blocks.push_back(block);
        Some(rows)
    }

    fn insert(&self, table_id: u64, index: usize, rows: Arc<Vec<Row>>) {
        if self.limit == 0 {
            return;
        }
        let mut blocks = self.blocks.lock().unwrap();
        if blocks
            .iter()
            .any(|b| b.table_id == table_id && b.index == index)
        {
            return;
        }
        if blocks.len() == self.limit {
            blocks.pop_front();
        }
        blocks.push_back(CachedBlock {
            table_id,
            index,
            rows,
        });
    }

    pub fn len(&self) -> usize {
        self.blocks.lock().unwrap().len()
    }
}

pub(crate) struct Table {
    pub id: u64,
    file: File,
    blocks: Vec<Block>,
    bloom: Bloom,
    pub bytes: u64,
}

impl Table {
    pub fn open(mut file: File, id: u64) -> Result<Self> {
        format::check_header(&mut file, MAGIC, id)?;
        let bytes = file.metadata()?.len();
        let index_end = bytes
            .checked_sub((FRAME_HEADER + 8) as u64)
            .filter(|&end| end >= FILE_HEADER)
            .ok_or(Error::Corrupt("table footer is missing"))?;
        file.seek(SeekFrom::Start(index_end))?;
        let footer = format::strict_frame(&mut file, 8)?;
        let index_offset = Input(&footer).u64()?;
        let index_size = index_end
            .checked_sub(index_offset)
            .filter(|&size| {
                size >= FRAME_HEADER as u64 && size <= (MAX_INDEX + FRAME_HEADER) as u64
            })
            .filter(|_| index_offset >= FILE_HEADER)
            .ok_or(Error::Corrupt("invalid table index location"))?;
        file.seek(SeekFrom::Start(index_offset))?;
        let meta = format::strict_frame(&mut file, index_size as usize - FRAME_HEADER)?;
        if file.stream_position()? != index_end {
            return Err(Error::Corrupt("table index size mismatch"));
        }
        let mut input = Input(&meta);
        let bloom = Bloom(input.take(BLOOM_BYTES)?.into());
        let count = input.u32()? as usize;
        if count > MAX_BLOCKS {
            return Err(Error::Corrupt("too many table blocks"));
        }
        let mut blocks: Vec<Block> = Vec::with_capacity(count);
        let mut expected = FILE_HEADER;
        for _ in 0..count {
            let offset = input.u64()?;
            let size = input.u32()? as usize;
            let first_len = input.u16()? as usize;
            let last_len = input.u16()? as usize;
            if offset != expected
                || !(FRAME_HEADER + 8..=MAX_BLOCK + FRAME_HEADER).contains(&size)
                || !(1..=MAX_KEY).contains(&first_len)
                || !(1..=MAX_KEY).contains(&last_len)
            {
                return Err(Error::Corrupt("invalid block index"));
            }
            let first = input.take(first_len)?.to_vec();
            let last = input.take(last_len)?.to_vec();
            if first > last || blocks.last().is_some_and(|block| block.last >= first) {
                return Err(Error::Corrupt("unsorted block index"));
            }
            expected += size as u64;
            blocks.push(Block {
                offset,
                size,
                first,
                last,
            });
        }
        input.finish()?;
        if expected != index_offset {
            return Err(Error::Corrupt("blocks do not fill table"));
        }
        Ok(Self {
            id,
            file,
            blocks,
            bloom,
            bytes,
        })
    }

    fn read_block(&self, index: usize) -> Result<Arc<Vec<Row>>> {
        let block = &self.blocks[index];
        let mut bytes = vec![0; block.size];
        self.file.read_exact_at(&mut bytes, block.offset)?;
        let mut cursor = bytes.as_slice();
        let body = format::strict_frame(&mut cursor, MAX_BLOCK)?;
        if !cursor.is_empty() {
            return Err(Error::Corrupt("trailing bytes after table block"));
        }
        let mut input = Input(&body);
        let mut rows: Vec<Row> = Vec::new();
        while !input.0.is_empty() {
            let row = Row::decode(&mut input)?;
            if rows.last().is_some_and(|last| last.key >= row.key)
                || !self.bloom.may_contain(&row.key)
            {
                return Err(Error::Corrupt("table row violates index invariants"));
            }
            rows.push(row);
        }
        if rows.first().map(|row| &row.key) != Some(&block.first)
            || rows.last().map(|row| &row.key) != Some(&block.last)
        {
            return Err(Error::Corrupt("block fences disagree with table rows"));
        }
        Ok(Arc::new(rows))
    }

    fn block(&self, index: usize, cache: &Cache) -> Result<Arc<Vec<Row>>> {
        if let Some(rows) = cache.get(self.id, index) {
            return Ok(rows);
        }
        let rows = self.read_block(index)?;
        cache.insert(self.id, index, Arc::clone(&rows));
        Ok(rows)
    }

    pub fn lookup(&self, key: &[u8], cache: &Cache) -> Result<Option<Row>> {
        if !self.bloom.may_contain(key) {
            return Ok(None);
        }
        let index = self
            .blocks
            .partition_point(|block| block.last.as_slice() < key);
        if !self
            .blocks
            .get(index)
            .is_some_and(|block| block.first.as_slice() <= key)
        {
            return Ok(None);
        }
        let rows = self.block(index, cache)?;
        Ok(rows
            .binary_search_by(|row| row.key.as_slice().cmp(key))
            .ok()
            .map(|index| rows[index].clone()))
    }

    pub fn rows<'a>(&'a self, start: &'a [u8], cache: &'a Cache) -> Rows<'a> {
        let index = self
            .blocks
            .partition_point(|block| block.last.as_slice() < start);
        Rows {
            table: self,
            index,
            cache,
            start,
            block: None,
            row: 0,
        }
    }

    pub fn verify(&self) -> Result<(usize, usize, usize)> {
        let mut records = 0;
        let mut tombstones = 0;
        for index in 0..self.blocks.len() {
            let rows = self.read_block(index)?;
            records += rows.len();
            tombstones += rows.iter().filter(|row| row.value.is_none()).count();
        }
        Ok((self.blocks.len(), records, tombstones))
    }
}

pub(crate) struct Rows<'a> {
    table: &'a Table,
    index: usize,
    cache: &'a Cache,
    start: &'a [u8],
    block: Option<Arc<Vec<Row>>>,
    row: usize,
}

impl Iterator for Rows<'_> {
    type Item = Result<Row>;

    fn next(&mut self) -> Option<Self::Item> {
        if let Some(rows) = &self.block {
            if let Some(row) = rows.get(self.row) {
                self.row += 1;
                return Some(Ok(row.clone()));
            }
        }
        if self.index >= self.table.blocks.len() {
            return None;
        }
        let index = self.index;
        self.index += 1;
        match self.table.block(index, self.cache) {
            Ok(rows) => {
                self.row = rows.partition_point(|row| row.key.as_slice() < self.start);
                self.block = Some(rows);
                self.next()
            }
            Err(error) => {
                self.index = self.table.blocks.len();
                self.block = None;
                Some(Err(error))
            }
        }
    }
}

pub(crate) struct Writer {
    file: File,
    body: Vec<u8>,
    blocks: Vec<Block>,
    first: Vec<u8>,
    last: Vec<u8>,
    bloom: Bloom,
}

impl Writer {
    pub fn start(mut file: File, id: u64) -> Result<Self> {
        format::write_header(&mut file, MAGIC, id)?;
        Ok(Self {
            file,
            body: Vec::new(),
            blocks: Vec::new(),
            first: Vec::new(),
            last: Vec::new(),
            bloom: Bloom(vec![0; BLOOM_BYTES].into()),
        })
    }

    pub fn insert(&mut self, key: &[u8], value: Option<&[u8]>) -> Result<()> {
        if self.body.is_empty() {
            self.first = key.to_vec();
        }
        self.last = key.to_vec();
        self.bloom.insert(key);
        format::encode_row(&mut self.body, key, value);
        if self.body.len() >= TARGET_BLOCK {
            self.flush_block()?;
        }
        Ok(())
    }

    fn flush_block(&mut self) -> Result<()> {
        if self.body.is_empty() {
            return Ok(());
        }
        if self.blocks.len() == MAX_BLOCKS {
            return Err(Error::Limit("table block capacity reached"));
        }
        let offset = self.file.stream_position()?;
        let frame = format::frame(&self.body);
        self.file.write_all(&frame)?;
        self.blocks.push(Block {
            offset,
            size: frame.len(),
            first: std::mem::take(&mut self.first),
            last: self.last.clone(),
        });
        self.body.clear();
        Ok(())
    }

    pub fn finish(mut self) -> Result<()> {
        self.flush_block()?;
        let offset = self.file.stream_position()?;
        let mut meta = self.bloom.0.into_vec();
        meta.extend((self.blocks.len() as u32).to_le_bytes());
        for block in self.blocks {
            meta.extend(block.offset.to_le_bytes());
            meta.extend((block.size as u32).to_le_bytes());
            meta.extend((block.first.len() as u16).to_le_bytes());
            meta.extend((block.last.len() as u16).to_le_bytes());
            meta.extend(block.first);
            meta.extend(block.last);
        }
        self.file.write_all(&format::frame(&meta))?;
        self.file.write_all(&format::frame(&offset.to_le_bytes()))?;
        self.file.sync_all()?;
        Ok(())
    }
}
