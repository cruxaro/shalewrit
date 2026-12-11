use std::io::{Read, Write};

use crate::{Error, MAX_KEY, MAX_VALUE, Result};

pub(crate) const FRAME_HEADER: usize = 12;
pub(crate) const MAX_ROW: usize = 7 + MAX_KEY + MAX_VALUE;

const fn crc_table() -> [u32; 256] {
    let mut table = [0; 256];
    let mut byte = 0;
    while byte < 256 {
        let mut crc = byte as u32;
        let mut bit = 0;
        while bit < 8 {
            crc = (crc >> 1) ^ (0xedb8_8320 & (0_u32.wrapping_sub(crc & 1)));
            bit += 1;
        }
        table[byte] = crc;
        byte += 1;
    }
    table
}

const CRC_TABLE: [u32; 256] = crc_table();

fn crc(bytes: &[u8]) -> u32 {
    !bytes.iter().fold(!0, |state, &byte| {
        (state >> 8) ^ CRC_TABLE[((state ^ u32::from(byte)) & 255) as usize]
    })
}

pub(crate) fn frame(body: &[u8]) -> Vec<u8> {
    let len = u32::try_from(body.len()).expect("bounded frame");
    let mut bytes = Vec::with_capacity(FRAME_HEADER + body.len());
    bytes.extend(len.to_le_bytes());
    bytes.extend((!len).to_le_bytes());
    bytes.extend(crc(body).to_le_bytes());
    bytes.extend(body);
    bytes
}

pub(crate) enum Frame {
    Data(Vec<u8>),
    End,
    Partial,
}

pub(crate) fn read_frame(reader: &mut impl Read, max: usize) -> Result<Frame> {
    let mut header = [0; FRAME_HEADER];
    loop {
        match reader.read(&mut header[..1]) {
            Ok(0) => return Ok(Frame::End),
            Ok(_) => break,
            Err(error) if error.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(error) => return Err(error.into()),
        }
    }
    match reader.read_exact(&mut header[1..]) {
        Err(error) if error.kind() == std::io::ErrorKind::UnexpectedEof => {
            return Ok(Frame::Partial);
        }
        result => result?,
    }
    let mut header = Input(&header);
    let len = header.u32()?;
    let complement = header.u32()?;
    let checksum = header.u32()?;
    if len != !complement || len as usize > max {
        return Err(Error::Corrupt("invalid frame length"));
    }
    let mut body = vec![0; len as usize];
    match reader.read_exact(&mut body) {
        Err(error) if error.kind() == std::io::ErrorKind::UnexpectedEof => {
            return Ok(Frame::Partial);
        }
        result => result?,
    }
    if crc(&body) != checksum {
        return Err(Error::Corrupt("frame checksum mismatch"));
    }
    Ok(Frame::Data(body))
}

pub(crate) fn strict_frame(reader: &mut impl Read, max: usize) -> Result<Vec<u8>> {
    match read_frame(reader, max)? {
        Frame::Data(data) => Ok(data),
        _ => Err(Error::Corrupt("missing or incomplete frame")),
    }
}

pub(crate) fn write_header(file: &mut impl Write, magic: &[u8; 8], id: u64) -> Result<()> {
    let mut header = magic.to_vec();
    header.extend(id.to_le_bytes());
    file.write_all(&frame(&header))?;
    Ok(())
}

pub(crate) const FILE_HEADER: u64 = (FRAME_HEADER + 16) as u64;

pub(crate) fn check_header(file: &mut impl Read, magic: &[u8; 8], id: u64) -> Result<()> {
    let body = strict_frame(file, 16)?;
    let mut input = Input(&body);
    if input.take(8)? != magic || input.u64()? != id {
        return Err(Error::Corrupt("wrong file type or generation"));
    }
    input.finish()
}

pub(crate) fn encode_row(bytes: &mut Vec<u8>, key: &[u8], value: Option<&[u8]>) {
    bytes.extend((key.len() as u16).to_le_bytes());
    bytes.extend((value.map_or(0, |value| value.len()) as u32).to_le_bytes());
    bytes.push(u8::from(value.is_some()));
    bytes.extend(key);
    if let Some(value) = value {
        bytes.extend(value);
    }
}

#[derive(Clone)]
pub(crate) struct Row {
    pub key: Vec<u8>,
    pub value: Option<Vec<u8>>,
}

impl Row {
    pub fn decode(input: &mut Input<'_>) -> Result<Self> {
        let key_len = input.u16()? as usize;
        let value_len = input.u32()? as usize;
        let tag = input.take(1)?[0];
        if key_len == 0 || key_len > MAX_KEY || value_len > MAX_VALUE {
            return Err(Error::Corrupt("row size exceeds format bounds"));
        }
        let key = input.take(key_len)?.to_vec();
        let value = match tag {
            0 if value_len == 0 => None,
            1 => Some(input.take(value_len)?.to_vec()),
            _ => return Err(Error::Corrupt("invalid row operation")),
        };
        Ok(Self { key, value })
    }
}

pub(crate) struct Input<'a>(pub &'a [u8]);

impl<'a> Input<'a> {
    pub fn take(&mut self, len: usize) -> Result<&'a [u8]> {
        let (read, remaining) = self
            .0
            .split_at_checked(len)
            .ok_or(Error::Corrupt("incomplete record"))?;
        self.0 = remaining;
        Ok(read)
    }

    pub fn u16(&mut self) -> Result<u16> {
        Ok(u16::from_le_bytes(self.take(2)?.try_into().unwrap()))
    }

    pub fn u32(&mut self) -> Result<u32> {
        Ok(u32::from_le_bytes(self.take(4)?.try_into().unwrap()))
    }

    pub fn u64(&mut self) -> Result<u64> {
        Ok(u64::from_le_bytes(self.take(8)?.try_into().unwrap()))
    }

    pub fn finish(self) -> Result<()> {
        if self.0.is_empty() {
            Ok(())
        } else {
            Err(Error::Corrupt("trailing bytes in record"))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn checksum_reference_vector() {
        assert_eq!(crc(b"123456789"), 0xcbf4_3926);
    }
}
