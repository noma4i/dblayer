//! Remote peer of the sealed profile: opens requests and seals answers. The shared server contract decides each request.
use aes_gcm::aead::{Aead, KeyInit, Payload};
use aes_gcm::{Aes256Gcm, Nonce};
use base64::engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD};
use base64::Engine;
use rand_core::{OsRng, RngCore};
use rsa::pkcs8::EncodePublicKey;
use rsa::{Oaep, RsaPrivateKey};
use serde_json::{json, Value};
use sha1::Sha1;
use sha2::{Digest, Sha256};

use crate::server_contract::{Admission, Contract, Request};

fn decoded(part: &str) -> Vec<u8> { URL_SAFE_NO_PAD.decode(part).unwrap() }

pub(super) struct Peer { key: RsaPrivateKey, pub(super) contract: Contract<String> }

impl Peer {
    /// A peer with a fresh key, the public key it announces and the pin of that key.
    pub(super) fn new() -> (Self, String, String) {
        let key = RsaPrivateKey::new(&mut OsRng, 3072).unwrap();
        let der = key.to_public_key().to_public_key_der().unwrap();
        let pin = Sha256::digest(der.as_bytes()).iter().map(|byte| format!("{byte:02x}")).collect();
        let public = STANDARD.encode(der.as_bytes());
        (Self { key, contract: Contract::new() }, public, pin)
    }

    pub(super) fn open(&self, token: &str) -> Value { serde_json::from_slice(&self.open_bytes(token)).unwrap() }

    /// The decrypted request text as sent, with the order of nested members that a parsed value loses.
    pub(super) fn open_bytes(&self, token: &str) -> Vec<u8> {
        let parts: Vec<&str> = token.split('.').collect();
        let cek = self.key.decrypt(Oaep::new::<Sha1>(), &decoded(parts[1])).unwrap();
        let sealed = [decoded(parts[3]), decoded(parts[4])].concat();
        let cipher = Aes256Gcm::new_from_slice(&cek).unwrap();
        cipher.decrypt(Nonce::from_slice(&decoded(parts[2])), Payload { msg: &sealed, aad: parts[0].as_bytes() }).unwrap()
    }

    /// The sealed answer the contract gives to `plain`; `fresh` builds the body only for a request it admits as new,
    /// so nothing of a replay or a refusal reaches the script of the test. `None`: the pair came with two bodies.
    pub(super) fn exchange(&mut self, plain: &Value, fresh: impl FnOnce(&mut Contract<String>) -> Value) -> Option<String> {
        let request = Request::from_wire("peer", plain);
        match self.contract.admit(&request) {
            Admission::Stored(answer) => Some(answer),
            // A refusal before execution spends no number, so its answer carries none.
            Admission::Refused(body) => {
                let mut unspent = plain.clone();
                unspent["sequence"] = Value::Null;
                Some(seal(&unspent, body))
            }
            Admission::TwoBodies => None,
            Admission::Fresh => {
                let body = fresh(&mut self.contract);
                let answer = seal(plain, body);
                self.contract.settle(&request, answer.clone());
                Some(answer)
            }
        }
    }
}

/// The sealed answer to `plain`: its request id and sequence around `body`.
pub(super) fn seal(plain: &Value, body: Value) -> String {
    let content = json!({ "requestId": plain["requestId"], "sequence": plain["sequence"], "body": body }).to_string();
    let header = URL_SAFE_NO_PAD.encode(r#"{"alg":"dir","enc":"A256GCM"}"#);
    let mut iv = [0_u8; 12];
    OsRng.fill_bytes(&mut iv);
    let cipher = Aes256Gcm::new_from_slice(&decoded(plain["responseKey"].as_str().unwrap())).unwrap();
    let sealed = cipher.encrypt(Nonce::from_slice(&iv), Payload { msg: content.as_bytes(), aad: header.as_bytes() }).unwrap();
    let (text, tag) = sealed.split_at(sealed.len() - 16);
    [header, String::new(), URL_SAFE_NO_PAD.encode(iv), URL_SAFE_NO_PAD.encode(text), URL_SAFE_NO_PAD.encode(tag)].join(".")
}
