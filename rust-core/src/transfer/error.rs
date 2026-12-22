use std::fmt;

#[derive(Debug)]
pub struct TransferError {
    code: String,
    message: String,
    cause: Option<Box<dyn std::error::Error + Send + Sync>>,
}

impl TransferError {
    pub fn new(code: impl Into<String>, message: impl Into<String>) -> Self {
        Self { code: code.into(), message: message.into(), cause: None }
    }

    pub fn with_cause<E>(code: impl Into<String>, message: impl Into<String>, cause: E) -> Self
    where E: std::error::Error + Send + Sync + 'static {
        Self { code: code.into(), message: message.into(), cause: Some(Box::new(cause)) }
    }

    pub fn code(&self) -> &str { &self.code }
    pub fn message(&self) -> &str { &self.message }
}

impl fmt::Display for TransferError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{}: {}", self.code, self.message)
    }
}

impl std::error::Error for TransferError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        self.cause.as_deref().map(|error| error as &(dyn std::error::Error + 'static))
    }
}
