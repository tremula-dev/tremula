//! Reads the CBOR of Tremula's wire protocol, without building anything.

use crate::schema::Problem;

pub struct Reader<'a> {
    bytes: &'a [u8],
    at: usize,
}

pub enum Item<'a> {
    Null,
    Boolean(bool),
    Integer(i64),
    Float(f64),
    Text(&'a str),
    Bytes(&'a [u8]),
    Timestamp,
    /// So many items follow.
    List(u64),
    Set(u64),
    /// So many pairs of a text and a value follow.
    Map(u64),
}

fn broken() -> Problem {
    Problem::new("unreadable", "the value can't be read".into())
}

impl<'a> Reader<'a> {
    pub fn new(bytes: &'a [u8]) -> Self {
        Reader { bytes, at: 0 }
    }

    fn take(&mut self, size: usize) -> Result<&'a [u8], Problem> {
        let end = self.at.checked_add(size).filter(|end| *end <= self.bytes.len()).ok_or_else(broken)?;
        let part = &self.bytes[self.at..end];
        self.at = end;
        Ok(part)
    }

    fn head(&mut self) -> Result<(u8, u8, u64), Problem> {
        let first = self.take(1)?[0];
        let (major, info) = (first >> 5, first & 31);
        let value = match info {
            0..=23 => info as u64,
            24..=27 => self.take(1 << (info - 24))?.iter().fold(0, |sum, byte| sum << 8 | *byte as u64),
            _ => return Err(broken()),
        };
        Ok((major, info, value))
    }

    pub fn next(&mut self) -> Result<Item<'a>, Problem> {
        let (major, info, value) = self.head()?;
        Ok(match major {
            0 => Item::Integer(i64::try_from(value).map_err(|_| broken())?),
            1 => Item::Integer(-1 - i64::try_from(value).map_err(|_| broken())?),
            2 => Item::Bytes(self.take(value as usize)?),
            3 => Item::Text(std::str::from_utf8(self.take(value as usize)?).map_err(|_| broken())?),
            4 => Item::List(value),
            5 => Item::Map(value),
            6 => match (value, self.next()?) {
                (0 | 1, _) => Item::Timestamp,
                (_, Item::List(size)) => Item::Set(size),
                _ => return Err(broken()),
            },
            _ => match info {
                20 | 21 => Item::Boolean(info == 21),
                22 | 23 => Item::Null,
                25 => Item::Float(half(value as u16)),
                26 => Item::Float(f32::from_bits(value as u32) as f64),
                27 => Item::Float(f64::from_bits(value)),
                _ => return Err(broken()),
            },
        })
    }

    pub fn key(&mut self) -> Result<&'a str, Problem> {
        match self.next()? {
            Item::Text(key) => Ok(key),
            _ => Err(broken()),
        }
    }

    pub fn skip(&mut self) -> Result<(), Problem> {
        let count = match self.next()? {
            Item::List(size) | Item::Set(size) => size,
            Item::Map(size) => size * 2,
            _ => 0,
        };
        (0..count).try_for_each(|_| self.skip())
    }

    /// What hasn't been read yet.
    pub fn rest(&self) -> &'a [u8] {
        &self.bytes[self.at..]
    }

    /// The bytes of the next value.
    pub fn slice(&mut self) -> Result<&'a [u8], Problem> {
        let start = self.at;
        self.skip()?;
        Ok(&self.bytes[start..self.at])
    }
}

fn half(bits: u16) -> f64 {
    let (exponent, mantissa) = ((bits >> 10 & 31) as i32, (bits & 1023) as f64);
    let value = match exponent {
        0 => mantissa * 2f64.powi(-24),
        31 if mantissa == 0.0 => f64::INFINITY,
        31 => f64::NAN,
        _ => (1024.0 + mantissa) * 2f64.powi(exponent - 25),
    };
    if bits >> 15 == 1 { -value } else { value }
}
