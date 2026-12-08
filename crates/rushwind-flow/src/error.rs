//! The engine's error type: one enum carrying every sentinel the upstream
//! package exported as `errors.New`, plus the host SPI failures.

use std::fmt;

/// Everything the engine can fail with.
///
/// The sentinels ([`FlowError::NotFound`] through [`FlowError::Script`]) match
/// the upstream `Err*` values one-to-one, so a ported host keeps its
/// `errors.Is`-style branches as `matches!`.
#[derive(Debug)]
pub enum FlowError {
    /// A definition, instance, task or token does not exist.
    NotFound(String),
    /// A definition failed validation.
    InvalidDefinition(String),
    /// An illegal state transition (completing a finished task, …).
    InvalidState(String),
    /// The actor may not perform this operation (not the assignee, …).
    Forbidden(String),
    /// A required SPI is missing (no identity provider but a `LEADER` rule).
    NotConfigured(String),
    /// Expression evaluation failed; the engine fails closed.
    Expression(String),
    /// A script task failed.
    Script(String),
    /// The store failed underneath.
    Store(String),
    /// An importer refused the payload, or no importer matches.
    Import(String),
}

impl FlowError {
    /// The wire-level kind name, stable across messages.
    #[must_use]
    pub fn kind(&self) -> &'static str {
        match self {
            FlowError::NotFound(_) => "not_found",
            FlowError::InvalidDefinition(_) => "invalid_definition",
            FlowError::InvalidState(_) => "invalid_state",
            FlowError::Forbidden(_) => "forbidden",
            FlowError::NotConfigured(_) => "not_configured",
            FlowError::Expression(_) => "expression",
            FlowError::Script(_) => "script",
            FlowError::Store(_) => "store",
            FlowError::Import(_) => "import",
        }
    }

    /// The message without the kind prefix.
    #[must_use]
    pub fn message(&self) -> &str {
        match self {
            FlowError::NotFound(m)
            | FlowError::InvalidDefinition(m)
            | FlowError::InvalidState(m)
            | FlowError::Forbidden(m)
            | FlowError::NotConfigured(m)
            | FlowError::Expression(m)
            | FlowError::Script(m)
            | FlowError::Store(m)
            | FlowError::Import(m) => m,
        }
    }
}

impl fmt::Display for FlowError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "flow: {}: {}", self.kind(), self.message())
    }
}

impl std::error::Error for FlowError {}

/// Shorthand for a result carrying a [`FlowError`].
pub type Result<T> = std::result::Result<T, FlowError>;
