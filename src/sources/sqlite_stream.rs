//! Reads the rows of a SQLite file from a byte stream, in file order, without storing the file.
//!
//! Only table leaf pages and their overflow chains are looked at. The file does not say which table
//! a leaf belongs to before its end, so the caller tells rows apart by their number of columns.

use std::collections::{HashMap, VecDeque};
use std::io::Read;

use anyhow::{Context, ensure};

const TABLE_LEAF: u8 = 0x0d;
/// The first byte of an overflow page is the top byte of a page number. Below this many pages it
/// can't be mistaken for a table leaf.
const MAX_PAGES: u32 = 0x0a00_0000;
/// How many pages back a row may point to for its overflow.
const KEPT_PAGES: usize = 16_384;
/// Rows waiting for a page further on; more means the file isn't laid out in row order.
const MAX_WAITING: usize = 100_000;

#[derive(Debug, Clone, PartialEq)]
pub enum Value {
    Null,
    Int(i64),
    Real(f64),
    Text(String),
}

impl Value {
    pub const fn as_int(&self) -> Option<i64> {
        if let Self::Int(value) = self { Some(*value) } else { None }
    }

    pub const fn as_real(&self) -> Option<f64> {
        match self {
            Self::Int(value) => Some(*value as f64),
            Self::Real(value) => Some(*value),
            _ => None,
        }
    }

    pub fn into_text(self) -> Option<String> {
        if let Self::Text(value) = self { Some(value) } else { None }
    }
}

pub struct Row {
    pub id: i64,
    pub columns: Vec<Value>,
}

struct Partial {
    id: i64,
    payload: Vec<u8>,
    size: usize,
}

pub struct Rows<R> {
    input: R,
    page_size: usize,
    usable: usize,
    page: u32,
    pages: u32,
    waiting: HashMap<u32, Partial>,
    kept: HashMap<u32, Box<[u8]>>,
    kept_order: VecDeque<u32>,
    ready: VecDeque<Row>,
    keep: fn(i64, usize) -> bool,
    lost: u64,
}

fn varint(bytes: &[u8], at: &mut usize) -> Option<u64> {
    let mut value = 0_u64;
    for i in 0..9 {
        let byte = *bytes.get(*at)?;
        *at += 1;
        if i == 8 {
            return Some(value << 8 | u64::from(byte));
        }
        value = value << 7 | u64::from(byte & 0x7f);
        if byte < 0x80 {
            return Some(value);
        }
    }
    None
}

fn be_u16(bytes: &[u8], at: usize) -> Option<usize> {
    Some(usize::from(u16::from_be_bytes(bytes.get(at..at + 2)?.try_into().ok()?)))
}

fn be_u32(bytes: &[u8], at: usize) -> Option<u32> {
    Some(u32::from_be_bytes(bytes.get(at..at + 4)?.try_into().ok()?))
}

/// Column types of a record and where its values start.
fn header(record: &[u8]) -> Option<(Vec<u64>, usize)> {
    let mut at = 0;
    let end = usize::try_from(varint(record, &mut at)?).ok()?;
    let mut types = Vec::new();
    while at < end {
        types.push(varint(record, &mut at)?);
    }
    Some((types, end))
}

fn decode(id: i64, record: &[u8]) -> Option<Row> {
    let (types, mut at) = header(record)?;
    let mut columns = Vec::with_capacity(types.len());
    for kind in types {
        let size = match kind {
            0 | 8 | 9 => 0,
            1..=4 => kind as usize,
            5 => 6,
            6 | 7 => 8,
            _ => usize::try_from(kind.checked_sub(12)? / 2).ok()?,
        };
        let bytes = record.get(at..at.checked_add(size)?)?;
        at += size;
        columns.push(match kind {
            0 => Value::Null,
            8 | 9 => Value::Int((kind - 8).cast_signed()),
            1..=6 => {
                let sign = if bytes[0] & 0x80 == 0 { 0 } else { -1 };
                Value::Int(bytes.iter().fold(sign, |value, byte| value << 8 | i64::from(*byte)))
            }
            7 => Value::Real(f64::from_be_bytes(bytes.try_into().ok()?)),
            _ => Value::Text(String::from_utf8_lossy(bytes).into_owned()),
        });
    }
    Some(Row { id, columns })
}

impl<R: Read> Rows<R> {
    /// `keep` gets a row's id and number of columns: false skips it without reading its overflow.
    pub fn new(mut input: R, keep: fn(i64, usize) -> bool) -> anyhow::Result<Self> {
        let mut start = [0_u8; 100];
        input.read_exact(&mut start).context("SQLite header")?;
        ensure!(start.starts_with(b"SQLite format 3\0"), "not a SQLite file");
        let page_size = match u16::from_be_bytes([start[16], start[17]]) {
            1 => 65_536,
            size => usize::from(size),
        };
        ensure!(page_size >= 512, "bad SQLite page size {page_size}");
        ensure!(start[56..60] == [0, 0, 0, 1], "the SQLite file is not UTF-8");
        let pages = u32::from_be_bytes([start[28], start[29], start[30], start[31]]);
        ensure!(
            pages < MAX_PAGES,
            "a SQLite file of {pages} pages is too large to read in passing"
        );
        let mut rest = vec![0; page_size - 100];
        input.read_exact(&mut rest).context("SQLite schema page")?;
        Ok(Self {
            input,
            page_size,
            usable: page_size - usize::from(start[20]),
            page: 1,
            pages,
            waiting: HashMap::new(),
            kept: HashMap::new(),
            kept_order: VecDeque::new(),
            ready: VecDeque::new(),
            keep,
            lost: 0,
        })
    }

    /// Rows left out because a page was damaged or out of reach.
    pub const fn lost(&self) -> u64 {
        self.lost
    }

    pub fn next_row(&mut self) -> anyhow::Result<Option<Row>> {
        loop {
            if let Some(row) = self.ready.pop_front() {
                return Ok(Some(row));
            }
            if self.page == self.pages {
                self.lost += self.waiting.len() as u64;
                self.waiting.clear();
                return Ok(None);
            }
            let mut page = vec![0; self.page_size].into_boxed_slice();
            self.input
                .read_exact(&mut page)
                .with_context(|| format!("page {} of {}", self.page + 1, self.pages))?;
            self.page += 1;
            if let Some(partial) = self.waiting.remove(&self.page) {
                self.append(partial, &page);
            } else if page[0] == TABLE_LEAF {
                self.leaf(&page);
            } else {
                self.kept.insert(self.page, page);
                self.kept_order.push_back(self.page);
                if self.kept_order.len() > KEPT_PAGES
                    && let Some(oldest) = self.kept_order.pop_front()
                {
                    self.kept.remove(&oldest);
                }
            }
            ensure!(
                self.waiting.len() <= MAX_WAITING,
                "the SQLite file is not laid out in row order"
            );
        }
    }

    fn leaf(&mut self, page: &[u8]) {
        let cells = be_u16(page, 3).unwrap_or_default();
        for i in 0..cells {
            if self.cell(page, 8 + 2 * i).is_none() {
                self.lost += 1;
            }
        }
    }

    fn cell(&mut self, page: &[u8], pointer: usize) -> Option<()> {
        let mut at = be_u16(page, pointer)?;
        let size = usize::try_from(varint(page, &mut at)?).ok()?;
        let id = varint(page, &mut at)?.cast_signed();
        let inline_max = self.usable - 35;
        let local = if size <= inline_max {
            size
        } else {
            let min = (self.usable - 12) * 32 / 255 - 23;
            let fitting = min + (size - min) % (self.usable - 4);
            if fitting <= inline_max { fitting } else { min }
        };
        let record = page.get(at..at + local)?;
        let (types, _) = header(record)?;
        if !(self.keep)(id, types.len()) {
            return Some(());
        }
        if local == size {
            self.ready.push_back(decode(id, record)?);
            return Some(());
        }
        let next = be_u32(page, at + local)?;
        let mut payload = Vec::with_capacity(size);
        payload.extend_from_slice(record);
        self.follow(next, Partial { id, payload, size });
        Some(())
    }

    fn follow(&mut self, next: u32, partial: Partial) {
        if let Some(page) = self.kept.remove(&next) {
            self.append(partial, &page);
        } else if next > self.page {
            self.waiting.insert(next, partial);
        } else {
            self.lost += 1;
        }
    }

    fn append(&mut self, mut partial: Partial, page: &[u8]) {
        let take = (partial.size - partial.payload.len()).min(self.usable - 4);
        partial.payload.extend_from_slice(&page[4..4 + take]);
        if partial.payload.len() < partial.size {
            self.follow(be_u32(page, 0).unwrap_or_default(), partial);
        } else if let Some(row) = decode(partial.id, &partial.payload) {
            self.ready.push_back(row);
        } else {
            self.lost += 1;
        }
    }
}
