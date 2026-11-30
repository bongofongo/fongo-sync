//! The Ed25519 and X25519 bytes a deployment has already stored or sent, made from fixed secrets:
//! keys, signatures, wrap keys, a sealed envelope, request headers and a signed create. Each is
//! both produced again and accepted as stored. A change here breaks every stored credential and
//! every deployed peer, so it needs a new format version, not an updated expectation.

use ed25519_dalek::{Signer, Verifier};
use fongo_sync_core::{Change, Gid, Hlc, Value};
use fongo_sync_protocol::api::CreateLibrary;
use fongo_sync_protocol::{
    DeviceId, EnvelopeError, LibraryId, LibraryKeys, RequestAuth, RequestError, Signature,
    SigningKey, VerifyingKey, WrapKey, WrapSecret, open, seal, sign_request, verify_envelope,
    verify_request,
};

const DEVICE_SEED: [u8; 32] = [0x33; 32];
const DEVICE_PUBLIC: &str = "17cb79fb2b4120f2b1ec65e4198d6e08b28e813feb01e4a400839b85e18080ce";
const DEVICE_ID: &str = "6c8f8607dbe87077a62a2990ce07d94a";
const MESSAGE: &[u8] = b"Middlemarch, chapter 1";
const MESSAGE_SIGNATURE: &str = "9a14b6f700e97992d0cd4238017758871775fe0c9dbf4a3df6c1c4e63a879c6b8409705a3654d37197ae28ebfee3a4672bb5386d68cb0c8b232da5bc9ad5e10a";
const RECOVERY_SEED: &str = "445154a405521dbd31539e1fb6a4ade4f836075d8a11570eb10e29af5eb5da0a";
const RECOVERY_PUBLIC: &str = "2845175550ba267d4747c3f9308b1bbbf7b14321d262313ec5b40d7c5e9385f3";
const ENVELOPE: &str = "01111111111111111111111111111111116c8f8607dbe87077a62a2990ce07d94a000000025555555555555555555555555555555555555555555555555884039d230e4c8fa9f7822b79e7cce236bb1a7e8662018af901a2a83c129e377dbe752127ca871e123cc322fae90d0aa4b03114957b88f758e8556af37280a9a6787aad380b86385c95a5b02f34bed675daa4cc3ca34bbe091fbc060f7969d914efbb04f5844eeedaf419fbe0184506a2857b262a6a90ce6a0bf2da4e754b3abab12e4def42b910f7fef54866da4a35d4d36e4c9b3078bf06";
const REQUEST_PATH: &str = "/v1/libraries/11111111111111111111111111111111/batches";
const REQUEST_SIGNATURE: &str = "5d645da508d0b2ac6449a12d00a7213b01dbe134ecdba06618674b6e44a0d7fd92401b9df48deb5ddcb348fc4d0f33227e6054972a9407484e910575db090809";
const CREATE: &str = r#"{"library":"11111111111111111111111111111111","device_key":"17cb79fb2b4120f2b1ec65e4198d6e08b28e813feb01e4a400839b85e18080ce","recovery_key":"2845175550ba267d4747c3f9308b1bbbf7b14321d262313ec5b40d7c5e9385f3","proof":"26e723baf5276c7b72f42061bb94b7740b50d5e4d2f61540b92027e994fa236e5b062f0745a9bbb7cbc7c308f0b83c59e50465aa24ff957051e3a0a974ce7b05","wrap_key":"ff2ee45601ec1b67310c7790404585ae697331eee1c1f8cf2419731c1fff3e6b","wrap_proof":"385f80227d509bccbafef498370a0245925e9bbee03457b9e4f57c3dc93391452d11c777b9d7bb098fcfcf9f311d66417993eb4c14f7fe1f1f546c7d1f7c7d0c","member_proof":"ed506ad4a2468d5a0eed8eec6bc4ed28e0961c218aba3b244b1d35ff3a768551"}"#;

/// The identity point: a public key of small order, under which a zero signature with the
/// identity as its R satisfies the verification equation for every message.
const SMALL_ORDER_KEY: &str = "0100000000000000000000000000000000000000000000000000000000000000";
const IDENTITY_SIGNATURE: &str = "01000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000";

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

fn unhex<const N: usize>(text: &str) -> [u8; N] {
    assert_eq!(text.len(), N * 2);
    let mut out = [0; N];
    for (i, byte) in out.iter_mut().enumerate() {
        *byte = u8::from_str_radix(&text[2 * i..2 * i + 2], 16).unwrap();
    }
    out
}

fn unhex_vec(text: &str) -> Vec<u8> {
    (0..text.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&text[i..i + 2], 16).unwrap())
        .collect()
}

fn keys() -> LibraryKeys {
    LibraryKeys::new(LibraryId([0x11; 16]), [0x22; 32])
}

fn device() -> SigningKey {
    SigningKey::from_bytes(&DEVICE_SEED)
}

fn changes() -> Vec<Change> {
    vec![Change {
        collection: "books".into(),
        gid: Gid([5; 16]),
        field: "title".into(),
        value: Value::Text("Middlemarch".into()),
        clock: Hlc {
            wall_ms: 1_700_000_000_000,
            counter: 1,
            node: Gid([6; 16]),
        },
    }]
}

fn stored_device_key() -> VerifyingKey {
    VerifyingKey::from_bytes(&unhex(DEVICE_PUBLIC)).unwrap()
}

/// `signature` with `L`, the group order, added to its scalar half: the same signature written
/// non-canonically.
fn non_canonical(signature: &Signature) -> Signature {
    const L: [u8; 32] = [
        0xed, 0xd3, 0xf5, 0x5c, 0x1a, 0x63, 0x12, 0x58, 0xd6, 0x9c, 0xf7, 0xa2, 0xde, 0xf9, 0xde,
        0x14, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0x10,
    ];
    let mut bytes = signature.to_bytes();
    let mut carry = 0u16;
    for (byte, l) in bytes[32..].iter_mut().zip(L) {
        let sum = u16::from(*byte) + u16::from(l) + carry;
        *byte = sum as u8;
        carry = sum >> 8;
    }
    assert_eq!(carry, 0);
    Signature::from_bytes(&bytes)
}

#[test]
fn rfc_8032_test_1_still_holds() {
    let key = SigningKey::from_bytes(&unhex(
        "9d61b19deffd5a60ba844af492ec2cc44449c5697b326919703bac031cae7f60",
    ));
    assert_eq!(
        hex(key.verifying_key().as_bytes()),
        "d75a980182b10ab7d54bfed3c964073a0ee172f3daa62325af021a68f707511a"
    );
    let signature: Signature = Signer::sign(&key, b"");
    assert_eq!(
        hex(&signature.to_bytes()),
        "e5564300c360ac729086e2cc806e828a84877f1eb8e5d974d873e065224901555fb8821590a33bacc61e39701cf9b46bd25bf5f0595bbe24655141438e7a100b"
    );
}

#[test]
fn device_and_recovery_keys_do_not_drift() {
    let device = device();
    assert_eq!(device.to_bytes(), DEVICE_SEED);
    assert_eq!(hex(device.verifying_key().as_bytes()), DEVICE_PUBLIC);
    assert_eq!(DeviceId::of(&device.verifying_key()).to_hex(), DEVICE_ID);
    assert_eq!(DeviceId::of(&stored_device_key()).to_hex(), DEVICE_ID);
    let signature: Signature = Signer::sign(&device, MESSAGE);
    assert_eq!(hex(&signature.to_bytes()), MESSAGE_SIGNATURE);
    let stored = Signature::from_bytes(&unhex(MESSAGE_SIGNATURE));
    assert!(stored_device_key().verify_strict(MESSAGE, &stored).is_ok());
    assert!(
        stored_device_key()
            .verify_strict(b"Middlemarch", &stored)
            .is_err()
    );

    let recovery = keys().recovery_signing_key();
    assert_eq!(hex(&recovery.to_bytes()), RECOVERY_SEED);
    assert_eq!(hex(recovery.verifying_key().as_bytes()), RECOVERY_PUBLIC);
}

#[test]
fn wrap_keys_do_not_drift() {
    for (secret, public) in [
        (
            [0; 32],
            "2fe57da347cd62431528daac5fbb290730fff684afc4cfc2ed90995f58cb3b74",
        ),
        (
            [0xff; 32],
            "847c0d2c375234f365e660955187a3735a0f7613d1609d3a6a4d8c53aeaa5a22",
        ),
        (
            [0x44; 32],
            "ff2ee45601ec1b67310c7790404585ae697331eee1c1f8cf2419731c1fff3e6b",
        ),
    ] {
        let secret = WrapSecret::from_bytes(&secret);
        assert_eq!(secret.wrap_key().to_hex(), public);
        assert_eq!(WrapKey::from_hex(public), Some(secret.wrap_key()));
    }
}

#[test]
fn a_sealed_envelope_does_not_drift_and_still_opens() {
    let sealed = seal(&changes(), &keys(), 2, &device(), [0x55; 24]);
    assert_eq!(hex(&sealed), ENVELOPE);

    let stored = unhex_vec(ENVELOPE);
    let envelope = verify_envelope(&stored, &stored_device_key()).unwrap();
    assert_eq!(envelope.device.to_hex(), DEVICE_ID);
    assert_eq!(envelope.epoch, 2);
    let opened = open(&stored, &keys(), |id| {
        (id.to_hex() == DEVICE_ID).then(stored_device_key)
    })
    .unwrap();
    assert_eq!(opened.changes, changes());

    let mut bad = stored.clone();
    let last = bad.len() - 1;
    bad[last] ^= 1;
    assert_eq!(
        verify_envelope(&bad, &stored_device_key()).err(),
        Some(EnvelopeError::BadSignature)
    );
}

#[test]
fn request_headers_do_not_drift_and_still_verify() {
    let auth = sign_request(
        &device(),
        "POST",
        REQUEST_PATH,
        b"{}",
        1_750_000_000,
        [0x66; 16],
    );
    let headers = auth
        .headers()
        .map(|(name, value)| format!("{name}: {value}"));
    assert_eq!(
        headers,
        [
            format!("x-fongo-device: {DEVICE_ID}"),
            "x-fongo-timestamp: 1750000000".into(),
            format!("x-fongo-nonce: {}", "66".repeat(16)),
            format!("x-fongo-signature: {REQUEST_SIGNATURE}"),
        ]
    );

    let stored =
        RequestAuth::from_headers(DEVICE_ID, "1750000000", &"66".repeat(16), REQUEST_SIGNATURE)
            .unwrap();
    let key = stored_device_key();
    let check = |auth: &RequestAuth, body: &[u8]| {
        verify_request(auth, &key, "POST", REQUEST_PATH, body, 1_750_000_000, 300)
    };
    assert_eq!(check(&stored, b"{}"), Ok(()));
    assert_eq!(check(&stored, b"{ }"), Err(RequestError::BadSignature));
}

#[test]
fn a_signed_create_does_not_drift_and_still_verifies() {
    let wrap = WrapSecret::from_bytes(&[0x44; 32]).wrap_key();
    let create = CreateLibrary::with_wrap_key(
        keys().id,
        &device(),
        keys().recovery_signing_key().verifying_key(),
        wrap,
    )
    .with_member_proof(&keys())
    .unwrap();
    assert_eq!(serde_json::to_string(&create).unwrap(), CREATE);

    let stored: CreateLibrary = serde_json::from_str(CREATE).unwrap();
    assert_eq!(stored, create);
    assert!(stored.verify());
    assert!(stored.verify_wrap());
    let wrap = stored.wrap.unwrap();
    assert!(wrap.verify(keys().id, &stored_device_key()));
    assert!(!wrap.verify(LibraryId([0x12; 16]), &stored_device_key()));
}

#[test]
fn bytes_that_are_no_public_key_are_refused() {
    let create = CREATE.replace(DEVICE_PUBLIC, &"02".repeat(32));
    assert!(serde_json::from_str::<CreateLibrary>(&create).is_err());
}

#[test]
fn a_non_canonical_signature_is_refused() {
    let key = stored_device_key();
    let stored = Signature::from_bytes(&unhex(MESSAGE_SIGNATURE));
    assert!(key.verify_strict(MESSAGE, &non_canonical(&stored)).is_err());

    let auth = sign_request(&device(), "GET", REQUEST_PATH, b"", 1000, [1; 16]);
    let stretched = RequestAuth {
        signature: non_canonical(&auth.signature),
        ..auth.clone()
    };
    let check =
        |auth: &RequestAuth| verify_request(auth, &key, "GET", REQUEST_PATH, b"", 1000, 300);
    assert_eq!(check(&auth), Ok(()));
    assert_eq!(check(&stretched), Err(RequestError::BadSignature));

    let mut envelope = unhex_vec(ENVELOPE);
    let at = envelope.len() - 64;
    let signature = Signature::from_bytes(&envelope[at..].try_into().unwrap());
    envelope[at..].copy_from_slice(&non_canonical(&signature).to_bytes());
    assert_eq!(
        verify_envelope(&envelope, &key).err(),
        Some(EnvelopeError::BadSignature)
    );

    let mut create: CreateLibrary = serde_json::from_str(CREATE).unwrap();
    create.proof = non_canonical(&create.proof);
    assert!(!create.verify());
    let mut create: CreateLibrary = serde_json::from_str(CREATE).unwrap();
    let wrap = create.wrap.as_mut().unwrap();
    wrap.wrap_proof = non_canonical(&wrap.wrap_proof);
    assert!(!create.verify_wrap());
}

#[test]
fn a_small_order_key_is_refused_though_its_forgery_satisfies_the_equation() {
    let weak = VerifyingKey::from_bytes(&unhex(SMALL_ORDER_KEY)).unwrap();
    let forged = Signature::from_bytes(&unhex(IDENTITY_SIGNATURE));
    assert!(Verifier::verify(&weak, MESSAGE, &forged).is_ok());
    assert!(weak.verify_strict(MESSAGE, &forged).is_err());

    let weak_id = DeviceId::of(&weak);
    let auth = RequestAuth {
        device: weak_id,
        timestamp: 1000,
        nonce: [1; 16],
        signature: forged,
    };
    assert_eq!(
        verify_request(&auth, &weak, "GET", REQUEST_PATH, b"", 1000, 300),
        Err(RequestError::BadSignature)
    );

    let mut envelope = unhex_vec(ENVELOPE);
    envelope[17..33].copy_from_slice(&weak_id.0);
    let at = envelope.len() - 64;
    envelope[at..].copy_from_slice(&forged.to_bytes());
    assert_eq!(
        verify_envelope(&envelope, &weak).err(),
        Some(EnvelopeError::BadSignature)
    );

    let create = CREATE
        .replace(DEVICE_PUBLIC, SMALL_ORDER_KEY)
        .replace(
            "26e723baf5276c7b72f42061bb94b7740b50d5e4d2f61540b92027e994fa236e5b062f0745a9bbb7cbc7c308f0b83c59e50465aa24ff957051e3a0a974ce7b05",
            IDENTITY_SIGNATURE,
        )
        .replace(
            "385f80227d509bccbafef498370a0245925e9bbee03457b9e4f57c3dc93391452d11c777b9d7bb098fcfcf9f311d66417993eb4c14f7fe1f1f546c7d1f7c7d0c",
            IDENTITY_SIGNATURE,
        );
    let create: CreateLibrary = serde_json::from_str(&create).unwrap();
    assert_eq!(create.device_key, weak);
    assert!(!create.verify());
    assert!(!create.verify_wrap());
}
