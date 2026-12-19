use std::error::Error;
use std::fmt;

/// A protocol-level failure with the same stable error code exposed by Java's
/// ProtocolException.getCode().
#[derive(Debug, Clone, Eq, PartialEq)]
pub struct ProtocolError {
    code: String,
    message: String,
    cause: Option<String>,
}

impl ProtocolError {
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

impl fmt::Display for ProtocolError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{}: {}", self.code, self.message)?;
        if let Some(cause) = &self.cause {
            write!(formatter, " ({cause})")?;
        }
        Ok(())
    }
}

impl Error for ProtocolError {}
