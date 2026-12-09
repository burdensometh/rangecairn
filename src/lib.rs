mod compaction;
pub mod engine;
pub mod mem;
mod recovery;
mod table;
mod visibility;
mod wal;

use std::fmt;
use std::io;

pub type Result<T> = std::result::Result<T, Error>;

#[derive(Debug)]
pub enum Error {
    Io(io::Error),
    Corrupt(String),
    Invalid(String),
    Busy(String),
    Stale(String),
    Closed(String),
}

impl Error {
    pub fn kind(&self) -> &'static str {
        match self {
            Self::Io(_) => "io",
            Self::Corrupt(_) => "corrupt",
            Self::Invalid(_) => "invalid",
            Self::Busy(_) => "busy",
            Self::Stale(_) => "stale",
            Self::Closed(_) => "closed",
        }
    }

    /// When this rejection is a backpressure response, return the hinted delay in
    /// milliseconds that a client should wait before retrying. The hint is embedded in
    /// the busy message as `retry-after=<ms>ms` (and the `retry_after_ms=<ms>` alias) so
    /// line-oriented protocol clients can read it without a structured error type.
    pub fn retry_after_ms(&self) -> Option<u64> {
        let message = self.to_string();
        let lowered = message.to_ascii_lowercase();
        for needle in ["retry-after=", "retry_after_ms=", "retry_after="] {
            if let Some(position) = lowered.find(needle) {
                let rest = &lowered[position + needle.len()..];
                let digits: String = rest.chars().take_while(|byte| byte.is_ascii_digit()).collect();
                if let Ok(ms) = digits.parse::<u64>() {
                    return Some(ms);
                }
            }
        }
        None
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(err) => write!(f, "{err}"),
            Self::Corrupt(message)
            | Self::Invalid(message)
            | Self::Busy(message)
            | Self::Stale(message)
            | Self::Closed(message) => f.write_str(message),
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io(err) => Some(err),
            _ => None,
        }
    }
}

impl From<io::Error> for Error {
    fn from(error: io::Error) -> Self {
        Self::Io(error)
    }
}

pub(crate) fn corrupt(message: impl Into<String>) -> Error {
    Error::Corrupt(message.into())
}

pub(crate) fn invalid(message: impl Into<String>) -> Error {
    Error::Invalid(message.into())
}
