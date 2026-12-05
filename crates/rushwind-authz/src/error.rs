//! The error taxonomy for authorization: one variant per failure mode in
//! the request path.
//!
//! Each variant carries an HTTP status and a stable machine-readable
//! code, exposed through [`AuthzError::status`] and
//! [`AuthzError::code`]. Only a plain authorization miss is 403 — a
//! malformed request is 400 and a rejected policy is 500, so a
//! configuration fault does not masquerade as "forbidden".
//!
//!
//! Engines produce these checks' inputs at the middleware layer — the
//! engine methods themselves always succeed; the taxonomy rides along
//! with the trait so a future middleware layer returns the same surface.

use std::fmt;

/// An authorization failure.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum AuthzError {
    /// The request context carries no authz claims to evaluate.
    MissingAuthClaims,
    /// The authz claims are malformed.
    InvalidClaims,
    /// An installed policy was rejected — a rule whose `effect` is not
    /// `allow` or `deny` (an effect only ever evaluated as allow would
    /// silently widen access; the install fails instead).
    InvalidPolicy,
}

impl AuthzError {
    /// The HTTP status anchored to this error: 403 for an authorization
    /// miss, 400 for malformed request claims, 500 for a rejected
    /// policy (an install-time configuration fault).
    pub const fn status(&self) -> u16 {
        match self {
            Self::MissingAuthClaims => 403,
            Self::InvalidClaims => 400,
            Self::InvalidPolicy => 500,
        }
    }

    /// The stable machine-readable code for this error.
    pub const fn code(&self) -> &'static str {
        match self {
            Self::MissingAuthClaims => "AUTHZ_MISSING_CLAIMS",
            Self::InvalidClaims => "AUTHZ_INVALID_CLAIMS",
            Self::InvalidPolicy => "AUTHZ_INVALID_POLICY",
        }
    }
}

impl fmt::Display for AuthzError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let msg = match self {
            Self::MissingAuthClaims => "context missing authz claims",
            Self::InvalidClaims => "invalid claims",
            Self::InvalidPolicy => "policy rejected: rule effect must be \"allow\" or \"deny\"",
        };
        write!(f, "{}: {}", self.code(), msg)
    }
}

impl std::error::Error for AuthzError {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_plain_miss_is_forbidden() {
        assert_eq!(AuthzError::MissingAuthClaims.status(), 403);
        assert_eq!(
            AuthzError::InvalidClaims.status(),
            400,
            "a malformed request is the caller's fault, not a denial"
        );
        assert_eq!(
            AuthzError::InvalidPolicy.status(),
            500,
            "a rejected policy is a configuration fault"
        );
    }
}
