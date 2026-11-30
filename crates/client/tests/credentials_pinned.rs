//! Credentials as a deployed device has stored them, in each format it reads, and the device offer
//! it hands over. Each is read back to the same keys and written again to the same bytes. A change
//! here locks devices out of their libraries, so it needs a new format, not an updated
//! expectation.

use fongo_sync_client::protocol::{LibraryId, WrapKey, sign_request};
use fongo_sync_client::{
    CREDENTIALS_FORMAT, CREDENTIALS_FORMAT_WITHOUT_WRAP, Credentials, DeviceOffer,
};

const DEVICE_PUBLIC: &str = "17cb79fb2b4120f2b1ec65e4198d6e08b28e813feb01e4a400839b85e18080ce";
const DEVICE_ID: &str = "6c8f8607dbe87077a62a2990ce07d94a";
const RECOVERY_PUBLIC: &str = "2845175550ba267d4747c3f9308b1bbbf7b14321d262313ec5b40d7c5e9385f3";
const WRAP_KEY: &str = "ff2ee45601ec1b67310c7790404585ae697331eee1c1f8cf2419731c1fff3e6b";
const WRAP_PROOF: &str = "385f80227d509bccbafef498370a0245925e9bbee03457b9e4f57c3dc93391452d11c777b9d7bb098fcfcf9f311d66417993eb4c14f7fe1f1f546c7d1f7c7d0c";
const RECOVERY_CODE: &str = "048H2-48H24-8H248-H248H-248H2-48J48-H248H-248H2-48H24-8H248-H248H-248H2-48H24-8H248-H248H-248QM-V3WJR";
const REQUEST_SIGNATURE: &str = "5d645da508d0b2ac6449a12d00a7213b01dbe134ecdba06618674b6e44a0d7fd92401b9df48deb5ddcb348fc4d0f33227e6054972a9407484e910575db090809";

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

fn unhex(text: &str) -> Vec<u8> {
    (0..text.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&text[i..i + 2], 16).unwrap())
        .collect()
}

fn stored_without_wrap() -> String {
    [
        "01",
        &"11".repeat(16),
        &"22".repeat(32),
        &"33".repeat(32),
        "00000007",
    ]
    .concat()
}

fn stored_with_wrap() -> String {
    [
        "02",
        &"11".repeat(16),
        &"22".repeat(32),
        &"33".repeat(32),
        "00000007",
        &"44".repeat(32),
    ]
    .concat()
}

fn check_common(credentials: &Credentials) {
    assert_eq!(credentials.library_id(), LibraryId([0x11; 16]));
    assert_eq!(credentials.library().secret(), &[0x22; 32]);
    assert_eq!(credentials.device().to_bytes(), [0x33; 32]);
    assert_eq!(
        hex(credentials.device().verifying_key().as_bytes()),
        DEVICE_PUBLIC
    );
    assert_eq!(credentials.device_id().to_hex(), DEVICE_ID);
    assert_eq!(credentials.epoch(), 7);
    assert_eq!(credentials.recovery_code(), RECOVERY_CODE);
    assert_eq!(
        hex(credentials
            .library()
            .recovery_signing_key()
            .verifying_key()
            .as_bytes()),
        RECOVERY_PUBLIC
    );
    let auth = sign_request(
        credentials.device(),
        "POST",
        "/v1/libraries/11111111111111111111111111111111/batches",
        b"{}",
        1_750_000_000,
        [0x66; 16],
    );
    assert_eq!(hex(&auth.signature.to_bytes()), REQUEST_SIGNATURE);
}

#[test]
fn credentials_of_the_format_without_a_wrap_secret_still_read() {
    let stored = unhex(&stored_without_wrap());
    assert_eq!(stored[0], CREDENTIALS_FORMAT_WITHOUT_WRAP);
    let credentials = Credentials::from_bytes(&stored).unwrap();
    check_common(&credentials);
    assert!(credentials.wrap_secret().is_none());
    assert_eq!(credentials.wrap_key(), None);
    assert!(credentials.device_offer().is_none());
    assert_eq!(hex(&credentials.to_bytes()), stored_without_wrap());
}

#[test]
fn credentials_with_a_wrap_secret_still_read() {
    let stored = unhex(&stored_with_wrap());
    assert_eq!(stored[0], CREDENTIALS_FORMAT);
    let credentials = Credentials::from_bytes(&stored).unwrap();
    check_common(&credentials);
    assert_eq!(credentials.wrap_secret().unwrap().as_bytes(), &[0x44; 32]);
    assert_eq!(credentials.wrap_key(), WrapKey::from_hex(WRAP_KEY));
    assert_eq!(hex(&credentials.to_bytes()), stored_with_wrap());

    let offer = credentials.device_offer().unwrap();
    assert_eq!(
        hex(&offer.to_bytes()),
        [DEVICE_PUBLIC, WRAP_KEY, WRAP_PROOF].concat()
    );
}

#[test]
fn a_stored_device_offer_still_reads_and_verifies() {
    let stored = unhex(&[DEVICE_PUBLIC, WRAP_KEY, WRAP_PROOF].concat());
    let offer = DeviceOffer::from_bytes(&stored).unwrap();
    assert_eq!(hex(offer.device_key.as_bytes()), DEVICE_PUBLIC);
    assert_eq!(offer.wrap.wrap_key.to_hex(), WRAP_KEY);
    assert!(offer.wrap.verify(LibraryId([0x11; 16]), &offer.device_key));
    assert!(!offer.wrap.verify(LibraryId([0x12; 16]), &offer.device_key));

    let not_a_point = unhex(&[&"02".repeat(32), WRAP_KEY, WRAP_PROOF].concat());
    assert_eq!(DeviceOffer::from_bytes(&not_a_point), None);

    let small_order = unhex(&["01", &"00".repeat(31), WRAP_KEY, "01", &"00".repeat(63)].concat());
    let offer = DeviceOffer::from_bytes(&small_order).unwrap();
    assert!(!offer.wrap.verify(LibraryId([0x11; 16]), &offer.device_key));
}
