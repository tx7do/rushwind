//! WebAuthn assertion engine for the Rust authentication contract.
//!
//! A WebAuthn login is an *assertion*: the authenticator signs the
//! server's challenge together with the RP ID and its own state, and
//! the server verifies that signature against the credential's stored
//! public key. The credential rides as a bearer token — a base64url
//! JSON envelope of the fields the browser's
//! `PublicKeyCredential` carries:
//!
//! ```json
//! {
//!   "id": "<base64url credential id>",
//!   "clientDataJSON": "<base64url>",
//!   "authenticatorData": "<base64url>",
//!   "signature": "<base64url DER>",
//!   "userHandle": "<base64url>"
//! }
//! ```
//!
//! Verification follows the WebAuthn assertion ceremony, in this order
//! (each step failing closed):
//!
//! 1. decode the envelope and its base64url fields;
//! 2. `clientDataJSON` must be JSON with `type: "webauthn.get"`, a
//!    `challenge` equal to the configured one, and an `origin` on the
//!    allowed list;
//! 3. `authenticatorData` must carry an RP ID hash matching the
//!    configured RP ID, and the user-present flag — and the
//!    user-verified flag when it is required;
//! 4. the credential id must resolve to a registered ES256 public key;
//! 5. the signature over `authenticatorData ‖ SHA-256(clientDataJSON)`
//!    must verify against that key;
//! 6. the signature counter must not have gone backwards for the
//!    credential (a counter of zero means "the authenticator keeps
//!    none" and is exempt).
//!
//! Only ES256 (`-7`) is accepted: it is what platform and roaming
//! authenticators emit and what `p256` verifies here. An RS256 or
//! EdDSA credential is refused as
//! [`AuthnError::UnsupportedSigningMethod`] rather than mis-verified.
//!
//! Two faces are honestly absent:
//!
//! - **`create_identity`** answers [`AuthnError::MissingKeyFunc`]: an
//!   assertion is minted by the *authenticator*, not by this engine, so
//!   there is no credential to fabricate. Registration (attestation) is
//!   a separate ceremony with its own CBOR/COSE parsing and is not
//!   modelled here; store the credential's public key at registration
//!   and hand it to [`WebauthnOptions::with_credential`].
//! - **replay**: the challenge is a fixed configured value, so a
//!   captured assertion replays until the challenge rotates. Rotate it
//!   per ceremony (the caller's job) and the assertion lifetime follows.
//!
//! The claims answer `sub` from the credential's registered user and
//! copy `userHandle` through as `user_handle` when present — as the
//! base64url string it arrived in, since the handle is opaque bytes.

#![deny(unsafe_code)]
#![deny(missing_docs)]

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine;
use p256::ecdsa::{signature::Verifier, Signature, VerifyingKey};
use p256::pkcs8::DecodePublicKey;
use rushwind_authn::{AuthClaims, Authenticator, AuthnError, CLAIM_FIELD_SUBJECT, SCHEME_BEARER};
use serde::Deserialize;
use sha2::{Digest, Sha256};

/// A registered credential: its ES256 public key (SPKI DER, base64url)
/// and the user it belongs to.
#[derive(Debug, Clone)]
pub struct Credential {
    /// The credential's public key, SPKI DER base64url-encoded.
    pub public_key: String,
    /// The user the credential authenticates — the `sub` claim.
    pub user: String,
}

/// Builder for [`WebauthnAuthenticator`].
pub struct WebauthnOptions {
    rp_id: String,
    challenge: String,
    origins: Vec<String>,
    credentials: HashMap<String, Credential>,
    require_user_verification: bool,
    counters: Arc<Mutex<HashMap<String, u32>>>,
}

impl WebauthnOptions {
    /// Builds options for `rp_id` (the effective domain, e.g.
    /// `example.com`) and the current ceremony `challenge`.
    pub fn new(rp_id: impl Into<String>, challenge: impl Into<String>) -> Self {
        Self {
            rp_id: rp_id.into(),
            challenge: challenge.into(),
            origins: Vec::new(),
            credentials: HashMap::new(),
            require_user_verification: false,
            counters: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    /// Allows `origin` (scheme and host, e.g. `https://example.com`).
    /// Without any allowed origin every assertion is refused — the
    /// origin check is never skipped.
    pub fn with_origin(mut self, origin: impl Into<String>) -> Self {
        self.origins.push(origin.into());
        self
    }

    /// Registers a credential id (base64url) and its ES256 public key
    /// (SPKI DER, base64url) for `user`.
    pub fn with_credential(
        mut self,
        credential_id: impl Into<String>,
        public_key: impl Into<String>,
        user: impl Into<String>,
    ) -> Self {
        self.credentials.insert(
            credential_id.into(),
            Credential {
                public_key: public_key.into(),
                user: user.into(),
            },
        );
        self
    }

    /// Requires the user-verified flag (a PIN or biometric check), not
    /// merely user presence.
    pub fn require_user_verification(mut self) -> Self {
        self.require_user_verification = true;
        self
    }
}

/// The WebAuthn assertion engine.
pub struct WebauthnAuthenticator {
    options: WebauthnOptions,
}

/// The decoded assertion envelope.
#[derive(Debug, Deserialize)]
struct Envelope {
    id: String,
    #[serde(default, rename = "clientDataJSON")]
    client_data_json: String,
    #[serde(default, rename = "authenticatorData")]
    authenticator_data: String,
    #[serde(default)]
    signature: String,
    #[serde(default, rename = "userHandle")]
    user_handle: String,
}

/// The `clientDataJSON` fields this engine reads.
#[derive(Debug, Deserialize)]
struct ClientData {
    #[serde(rename = "type")]
    kind: String,
    challenge: String,
    origin: String,
}

/// The `authenticatorData` flags byte position and the flags read.
const FLAG_USER_PRESENT: u8 = 0x01;
const FLAG_USER_VERIFIED: u8 = 0x04;
/// The RP ID hash is the first 32 bytes; the flags byte follows it.
const AUTH_DATA_MINIMUM: usize = 33;

impl WebauthnAuthenticator {
    /// Builds the engine from its options.
    pub fn new(options: WebauthnOptions) -> Self {
        Self { options }
    }

    /// Decodes a base64url field, mapping any failure to a malformed
    /// credential.
    fn decode(field: &str, value: &str) -> Result<Vec<u8>, AuthnError> {
        URL_SAFE_NO_PAD
            .decode(value)
            .map_err(|_| AuthnError::InvalidToken)
            .map(|bytes| {
                let _ = field;
                bytes
            })
    }

    /// The registered credential for `id`, if any.
    fn credential(&self, id: &str) -> Option<&Credential> {
        self.options.credentials.get(id)
    }
}

impl Authenticator for WebauthnAuthenticator {
    /// WebAuthn has no credential scheme in the `Authorization` sense —
    /// the envelope is the whole bearer token.
    fn scheme(&self) -> &'static str {
        SCHEME_BEARER
    }

    fn authenticate_token(&self, token: &str) -> Result<AuthClaims, AuthnError> {
        let envelope: Envelope =
            serde_json::from_str(token).map_err(|_| AuthnError::InvalidToken)?;
        let client_data = Self::decode("clientDataJSON", &envelope.client_data_json)?;
        let auth_data = Self::decode("authenticatorData", &envelope.authenticator_data)?;
        let signature = Self::decode("signature", &envelope.signature)?;
        if envelope.id.is_empty() || auth_data.len() < AUTH_DATA_MINIMUM {
            return Err(AuthnError::InvalidToken);
        }

        // The client data binds the ceremony: type, challenge, origin.
        let client: ClientData =
            serde_json::from_slice(&client_data).map_err(|_| AuthnError::InvalidToken)?;
        if client.kind != "webauthn.get" {
            return Err(AuthnError::InvalidToken);
        }
        if client.challenge != self.options.challenge {
            return Err(AuthnError::Unauthenticated);
        }
        if !self.options.origins.iter().any(|o| *o == client.origin) {
            return Err(AuthnError::Unauthenticated);
        }

        // The authenticator data binds the relying party and the flags.
        let expected_rp: [u8; 32] = Sha256::digest(self.options.rp_id.as_bytes()).into();
        if auth_data[..32] != expected_rp {
            return Err(AuthnError::Unauthenticated);
        }
        let flags = auth_data[32];
        if flags & FLAG_USER_PRESENT == 0 {
            return Err(AuthnError::Unauthenticated);
        }
        if self.options.require_user_verification && flags & FLAG_USER_VERIFIED == 0 {
            return Err(AuthnError::Unauthenticated);
        }

        let credential = self.credential(&envelope.id).ok_or(AuthnError::Unauthenticated)?;
        let key_der = Self::decode("public_key", &credential.public_key)?;
        let key = VerifyingKey::from_public_key_der(&key_der)
            .map_err(|_| AuthnError::GetKeyFailed)?;
        let signature = Signature::from_der(&signature).map_err(|_| AuthnError::Unauthenticated)?;

        // The signed message: authenticatorData ‖ SHA-256(clientDataJSON).
        let client_hash = Sha256::digest(&client_data);
        let mut signed = auth_data.clone();
        signed.extend_from_slice(&client_hash);
        key.verify(&signed, &signature)
            .map_err(|_| AuthnError::Unauthenticated)?;

        // The counter must not go backwards. Zero means the
        // authenticator keeps none; such a credential is exempt.
        let counter = u32::from_be_bytes(
            auth_data[33..37]
                .try_into()
                .map_err(|_| AuthnError::InvalidToken)?,
        );
        if counter != 0 {
            let mut counters = self.options.counters.lock().expect("webauthn counter lock");
            match counters.get(&envelope.id) {
                Some(seen) if counter <= *seen => return Err(AuthnError::Unauthenticated),
                _ => {
                    counters.insert(envelope.id.clone(), counter);
                }
            }
        }

        let mut claims = AuthClaims::new();
        claims.0.insert(
            CLAIM_FIELD_SUBJECT.to_string(),
            serde_json::Value::String(credential.user.clone()),
        );
        if !envelope.user_handle.is_empty() {
            claims.0.insert(
                "user_handle".to_string(),
                serde_json::Value::String(envelope.user_handle),
            );
        }
        Ok(claims)
    }

    /// Always [`AuthnError::MissingKeyFunc`] — an assertion is minted by
    /// the authenticator, not by this engine.
    fn create_identity(&self, _claims: &AuthClaims) -> Result<String, AuthnError> {
        Err(AuthnError::MissingKeyFunc)
    }
}
