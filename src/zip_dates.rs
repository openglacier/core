#![cfg_attr(rustfmt, rustfmt_skip)]
//! A zip read with the dates of its central directory in its local headers too. A workbook saved again by a document
//! server (SharePoint) keeps the date of its parts in their headers and has 1980 in the directory; Excel reads the
//! directory, calamine refuses the file. Only the dates are taken as the same: a size or a checksum that differs is refused.
use std::io::{Read, Result, Seek, SeekFrom};

#[derive(Clone)]
pub(crate) struct Dated<R> { inner: R, at: u64, /** The dates (time, day) and where they go, in order. */ dates: Vec<(u64, [u8; 4])> }

impl<R: Read + Seek> Dated<R> {
    /// `inner` as it is when it is no zip.
    pub(crate) fn new(mut inner: R) -> Result<Self> {
        let mut dates = Vec::new();
        if let Ok(mut archive) = zip::ZipArchive::new(&mut inner) {
            for index in 0..archive.len() {
                let Ok(part) = archive.by_index_raw(index) else { continue };
                // A date the directory has wrong is read as none: none in the header too.
                let ([a, b], [c, d]) = part.last_modified().map_or(([0; 2], [0; 2]), |date| (date.timepart().to_le_bytes(), date.datepart().to_le_bytes()));
                dates.push((part.header_start() + 10, [a, b, c, d]));
            }
        }
        dates.sort_unstable();
        inner.rewind()?;
        Ok(Self { inner, at: 0, dates })
    }
}

impl<R: Read> Read for Dated<R> {
    fn read(&mut self, buffer: &mut [u8]) -> Result<usize> {
        let read = self.inner.read(buffer)?;
        let (start, end) = (self.at, self.at + read as u64);
        let first = self.dates.partition_point(|(place, _)| place + 4 <= start);
        for (place, date) in self.dates[first..].iter().take_while(|(place, _)| *place < end) {
            for (place, byte) in (*place..).zip(date) { if (start..end).contains(&place) { buffer[(place - start) as usize] = *byte; } }
        }
        self.at = end;
        Ok(read)
    }
}

impl<R: Seek> Seek for Dated<R> {
    fn seek(&mut self, to: SeekFrom) -> Result<u64> { self.at = self.inner.seek(to)?; Ok(self.at) }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Cursor;

    /// A workbook whose parts have another date in their headers than in the directory.
    fn saved_again() -> Vec<u8> {
        let mut bytes = std::fs::read(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/import/workbook.xlsx")).unwrap();
        let starts: Vec<usize> = { let mut archive = zip::ZipArchive::new(Cursor::new(&bytes)).unwrap(); (0..archive.len()).map(|index| archive.by_index_raw(index).unwrap().header_start() as usize).collect() };
        for start in starts { bytes[start + 10..start + 14].copy_from_slice(&[0x53, 0x4E, 0x70, 0x56]); }
        bytes
    }
    #[test] fn a_workbook_saved_again_by_a_document_server_opens() { use calamine::{Reader, Xlsx}; assert!(Xlsx::new(Cursor::new(saved_again())).err().unwrap().to_string().contains("modified")); let mut book = Xlsx::new(Dated::new(Cursor::new(saved_again())).unwrap()).unwrap(); assert!(book.worksheet_range_at(0).unwrap().unwrap().get_size().0 > 1); }
    #[test] fn the_dates_are_the_same_whatever_the_size_of_the_reads() { let whole = { let mut out = Vec::new(); Dated::new(Cursor::new(saved_again())).unwrap().read_to_end(&mut out).unwrap(); out }; for size in [1, 3, 7] { let (mut reader, mut out, mut part) = (Dated::new(Cursor::new(saved_again())).unwrap(), Vec::new(), vec![0; size]); loop { let read = reader.read(&mut part).unwrap(); if read == 0 { break; } out.extend_from_slice(&part[..read]); } assert!(out == whole, "{size}"); } assert!(whole != saved_again()); let mut plain = String::new(); Dated::new(Cursor::new("a,b\n1,2")).unwrap().read_to_string(&mut plain).unwrap(); assert_eq!(plain, "a,b\n1,2"); }
}
