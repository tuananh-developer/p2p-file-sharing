use std::error::Error;
use std::fmt;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PeerError {
    code: String,
    message: String,
    cause: Option<String>,
}

impl PeerError {
    pub fn new(code: impl Into<String>, message: impl Into<String>) -> Self {
        Self {
            code: code.into(),
            message: message.into(),
            cause: None,
        }
    }

    pub fn with_cause(
        code: impl Into<String>,
        message: impl Into<String>,
        cause: impl fmt::Display,
    ) -> Self {
        Self {
            code: code.into(),
            message: message.into(),
            cause: Some(cause.to_string()),
        }
    }

    pub fn code(&self) -> &str {
        &self.code
    }

    pub fn message(&self) -> &str {
        &self.message
    }

    pub fn cause_message(&self) -> Option<&str> {
        self.cause.as_deref()
    }
}

impl fmt::Display for PeerError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{}: {}", self.code, self.message)?;
        if let Some(cause) = &self.cause {
            write!(formatter, " ({cause})")?;
        }
        Ok(())
    }
}

impl Error for PeerError {}

impl From<super::super::sharing::SharingError> for PeerError {
    fn from(error: super::super::sharing::SharingError) -> Self {
        let code = error.code().to_owned();
        let message = error.message().to_owned();
        Self::with_cause(code, message, error)
    }
}
