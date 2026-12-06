//! The WebAuthn assertion pins: every check in the ceremony, each one
//! failing closed.

use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine;
use p256::ecdsa::{signature::Signer, Signature, SigningKey};
use p256::pkcs8::EncodePublicKey;
use rushwind_authn::{Authenticator, AuthnError};
use rushwind_authn_webauthn::{WebauthnAuthenticator, WebauthnOptions};
use sha2::{Digest, Sha256};

const RP_ID: &str = "example.com";
const ORIGIN: &str = "https://example.com";
const CHALLENGE: &str = "challenge-abc";
const CREDENTIAL_ID: &str = "credential-1";

fn b64(bytes: &[u8]) -> String {
    URL_SAFE_NO_PAD.encode(bytes)
}

/// A signing key plus the engine that trusts it.
struct Fixture {
    key: SigningKey,
    engine: WebauthnAuthenticator,
}

fn fixture() -> Fixture {
    let key = SigningKey::from_bytes(&[7u8; 32].into()).expect("key");
    let public = key
        .verifying_key()
        .to_public_key_der()
        .expect("public der")
        .as_bytes()
        .to_vec();
    let engine = WebauthnAuthenticator::new(
        WebauthnOptions::new(RP_ID, CHALLENGE)
            .with_origin(ORIGIN)
            .with_credential(CREDENTIAL_ID, b64(&public), "alice"),
    );
    Fixture { key, engine }
}

fn client_data(kind: &str, challenge: &str, origin: &str) -> Vec<u8> {
    format!(r#"{{"type":"{kind}","challenge":"{challenge}","origin":"{origin}"}}"#).into_bytes()
}

fn auth_data(rp_id: &str, flags: u8, counter: u32) -> Vec<u8> {
    let mut bytes: Vec<u8> = Sha256::digest(rp_id.as_bytes()).to_vec();
    bytes.push(flags);
    bytes.extend_from_slice(&counter.to_be_bytes());
    bytes
}

/// A complete, valid assertion envelope, signed with `key`.
fn assertion(key: &SigningKey, client: &[u8], auth: &[u8]) -> String {
    let mut signed = auth.to_vec();
    signed.extend_from_slice(&Sha256::digest(client));
    let signature: Signature = key.sign(&signed);
    format!(
        r#"{{"id":"{CREDENTIAL_ID}","clientDataJSON":"{}","authenticatorData":"{}","signature":"{}","userHandle":"{}"}}"#,
        b64(client),
        b64(auth),
        b64(signature.to_der().as_bytes()),
        b64(b"alice-handle"),
    )
}

fn valid_assertion(fixture: &Fixture) -> String {
    assertion(
        &fixture.key,
        &client_data("webauthn.get", CHALLENGE, ORIGIN),
        &auth_data(RP_ID, 0x01, 1),
    )
}

#[test]
fn a_valid_assertion_authenticates_its_user() {
    let fixture = fixture();
    let claims = fixture
        .engine
        .authenticate_token(&valid_assertion(&fixture))
        .expect("verifies");
    assert_eq!(
        claims.get_subject().expect("subject"),
        "alice",
        "the registered user is the subject"
    );
    assert_eq!(
        claims.0.get("user_handle").and_then(|v| v.as_str()),
        Some(URL_SAFE_NO_PAD.encode(b"alice-handle").as_str()),
        "the user handle passes through base64url-encoded"
    );
}

#[test]
fn a_bad_signature_is_refused() {
    let fixture = fixture();
    let other = SigningKey::from_bytes(&[9u8; 32].into()).expect("key");
    let envelope = assertion(
        &other,
        &client_data("webauthn.get", CHALLENGE, ORIGIN),
        &auth_data(RP_ID, 0x01, 1),
    );
    assert!(matches!(
        fixture.engine.authenticate_token(&envelope),
        Err(AuthnError::Unauthenticated)
    ));
}

#[test]
fn a_tampered_client_data_is_refused() {
    let fixture = fixture();
    let mut envelope: serde_json::Value =
        serde_json::from_str(&valid_assertion(&fixture)).expect("json");
    envelope["clientDataJSON"] = serde_json::Value::String(b64(&client_data(
        "webauthn.get",
        CHALLENGE,
        "https://evil.example",
    )));
    assert!(matches!(
        fixture.engine.authenticate_token(&envelope.to_string()),
        Err(AuthnError::Unauthenticated)
    ));
}

#[test]
fn the_wrong_challenge_is_refused() {
    let fixture = fixture();
    let envelope = assertion(
        &fixture.key,
        &client_data("webauthn.get", "other-challenge", ORIGIN),
        &auth_data(RP_ID, 0x01, 1),
    );
    assert!(matches!(
        fixture.engine.authenticate_token(&envelope),
        Err(AuthnError::Unauthenticated)
    ));
}

#[test]
fn the_wrong_ceremony_type_is_refused() {
    let fixture = fixture();
    let envelope = assertion(
        &fixture.key,
        &client_data("webauthn.create", CHALLENGE, ORIGIN),
        &auth_data(RP_ID, 0x01, 1),
    );
    assert!(matches!(
        fixture.engine.authenticate_token(&envelope),
        Err(AuthnError::InvalidToken)
    ));
}

#[test]
fn an_unlisted_origin_is_refused() {
    let key = SigningKey::from_bytes(&[7u8; 32].into()).expect("key");
    let public = key
        .verifying_key()
        .to_public_key_der()
        .expect("der")
        .as_bytes()
        .to_vec();
    // No origin configured at all: nothing is allowed.
    let engine =
        WebauthnAuthenticator::new(WebauthnOptions::new(RP_ID, CHALLENGE).with_credential(
            CREDENTIAL_ID,
            b64(&public),
            "alice",
        ));
    let envelope = assertion(
        &key,
        &client_data("webauthn.get", CHALLENGE, ORIGIN),
        &auth_data(RP_ID, 0x01, 1),
    );
    assert!(matches!(
        engine.authenticate_token(&envelope),
        Err(AuthnError::Unauthenticated)
    ));
}

#[test]
fn a_foreign_rp_id_hash_is_refused() {
    let fixture = fixture();
    let envelope = assertion(
        &fixture.key,
        &client_data("webauthn.get", CHALLENGE, ORIGIN),
        &auth_data("evil.example", 0x01, 1),
    );
    assert!(matches!(
        fixture.engine.authenticate_token(&envelope),
        Err(AuthnError::Unauthenticated)
    ));
}

#[test]
fn a_missing_user_presence_flag_is_refused() {
    let fixture = fixture();
    let envelope = assertion(
        &fixture.key,
        &client_data("webauthn.get", CHALLENGE, ORIGIN),
        &auth_data(RP_ID, 0x00, 1),
    );
    assert!(matches!(
        fixture.engine.authenticate_token(&envelope),
        Err(AuthnError::Unauthenticated)
    ));
}

#[test]
fn user_verification_is_only_required_when_asked() {
    let fixture = fixture();
    // Presence set, verification clear: fine by default.
    let envelope = assertion(
        &fixture.key,
        &client_data("webauthn.get", CHALLENGE, ORIGIN),
        &auth_data(RP_ID, 0x01, 1),
    );
    fixture
        .engine
        .authenticate_token(&envelope)
        .expect("presence alone is enough by default");

    let key = SigningKey::from_bytes(&[7u8; 32].into()).expect("key");
    let public = key
        .verifying_key()
        .to_public_key_der()
        .expect("der")
        .as_bytes()
        .to_vec();
    let strict = WebauthnAuthenticator::new(
        WebauthnOptions::new(RP_ID, CHALLENGE)
            .with_origin(ORIGIN)
            .with_credential(CREDENTIAL_ID, b64(&public), "alice")
            .require_user_verification(),
    );
    assert!(matches!(
        strict.authenticate_token(&envelope),
        Err(AuthnError::Unauthenticated)
    ));
    let verified = assertion(
        &key,
        &client_data("webauthn.get", CHALLENGE, ORIGIN),
        &auth_data(RP_ID, 0x05, 1),
    );
    strict
        .authenticate_token(&verified)
        .expect("the verified flag satisfies the requirement");
}

#[test]
fn an_unknown_credential_is_refused() {
    let fixture = fixture();
    let envelope = valid_assertion(&fixture).replace(CREDENTIAL_ID, "other-credential");
    assert!(matches!(
        fixture.engine.authenticate_token(&envelope),
        Err(AuthnError::Unauthenticated)
    ));
}

#[test]
fn a_replayed_counter_is_refused() {
    let fixture = fixture();
    let first = assertion(
        &fixture.key,
        &client_data("webauthn.get", CHALLENGE, ORIGIN),
        &auth_data(RP_ID, 0x01, 5),
    );
    fixture.engine.authenticate_token(&first).expect("first");

    let same = assertion(
        &fixture.key,
        &client_data("webauthn.get", CHALLENGE, ORIGIN),
        &auth_data(RP_ID, 0x01, 5),
    );
    assert!(matches!(
        fixture.engine.authenticate_token(&same),
        Err(AuthnError::Unauthenticated)
    ));

    let later = assertion(
        &fixture.key,
        &client_data("webauthn.get", CHALLENGE, ORIGIN),
        &auth_data(RP_ID, 0x01, 6),
    );
    fixture
        .engine
        .authenticate_token(&later)
        .expect("a later counter passes");
}

#[test]
fn a_zero_counter_is_exempt_from_the_check() {
    let fixture = fixture();
    for _ in 0..3 {
        let envelope = assertion(
            &fixture.key,
            &client_data("webauthn.get", CHALLENGE, ORIGIN),
            &auth_data(RP_ID, 0x01, 0),
        );
        fixture
            .engine
            .authenticate_token(&envelope)
            .expect("a counterless authenticator never trips the check");
    }
}

#[test]
fn malformed_envelopes_are_refused() {
    let fixture = fixture();
    for token in [
        "not json",
        "{}",
        r#"{"id":"credential-1"}"#,
        r#"{"id":"","clientDataJSON":"","authenticatorData":"","signature":""}"#,
        r#"{"id":"credential-1","clientDataJSON":"!!!","authenticatorData":"AAAA","signature":"AAAA"}"#,
    ] {
        assert!(
            fixture.engine.authenticate_token(token).is_err(),
            "accepted {token}"
        );
    }
}

#[test]
fn a_short_authenticator_data_is_refused() {
    let fixture = fixture();
    let envelope = assertion(
        &fixture.key,
        &client_data("webauthn.get", CHALLENGE, ORIGIN),
        &auth_data(RP_ID, 0x01, 1)[..20],
    );
    assert!(matches!(
        fixture.engine.authenticate_token(&envelope),
        Err(AuthnError::InvalidToken)
    ));
}

#[test]
fn minting_is_reported_as_absent() {
    let fixture = fixture();
    assert!(matches!(
        fixture
            .engine
            .create_identity(&rushwind_authn::AuthClaims::new()),
        Err(AuthnError::MissingKeyFunc)
    ));
}

#[test]
fn the_engine_uses_the_bearer_scheme() {
    let fixture = fixture();
    assert_eq!(fixture.engine.scheme(), rushwind_authn::SCHEME_BEARER);
    let headers = vec![(
        "authorization".to_string(),
        format!("Bearer {}", valid_assertion(&fixture)),
    )];
    let claims = fixture
        .engine
        .authenticate(&headers)
        .expect("authenticates");
    assert_eq!(claims.get_subject().expect("subject"), "alice");
}
