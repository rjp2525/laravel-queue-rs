//! Laravel's `Illuminate\Encryption\Encrypter`, which encrypts the command of a job that
//! implements `ShouldBeEncrypted`.

use aes_gcm::{AeadInOut, Aes128Gcm, Aes256Gcm, KeyInit};
use base64::{Engine, engine::general_purpose::STANDARD as BASE64};
use cbc::cipher::{BlockModeDecrypt, BlockModeEncrypt, KeyIvInit, block_padding::Pkcs7};
use hmac::{Hmac, Mac};
use sha2::Sha256;

use crate::{Error, Result, php};

/// Encrypts and decrypts values the way Laravel's `Crypt` facade does, with `APP_KEY`.
#[derive(Clone)]
pub struct Encrypter {
    key: Vec<u8>,
    previous_keys: Vec<Vec<u8>>,
    cipher: Cipher,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Cipher {
    Aes128Cbc,
    Aes256Cbc,
    Aes128Gcm,
    Aes256Gcm,
}

impl Cipher {
    fn parse(name: &str) -> Option<Self> {
        match name.to_ascii_lowercase().as_str() {
            "aes-128-cbc" => Some(Self::Aes128Cbc),
            "aes-256-cbc" => Some(Self::Aes256Cbc),
            "aes-128-gcm" => Some(Self::Aes128Gcm),
            "aes-256-gcm" => Some(Self::Aes256Gcm),
            _ => None,
        }
    }

    fn key_len(self) -> usize {
        match self {
            Self::Aes128Cbc | Self::Aes128Gcm => 16,
            Self::Aes256Cbc | Self::Aes256Gcm => 32,
        }
    }

    fn aead(self) -> bool {
        matches!(self, Self::Aes128Gcm | Self::Aes256Gcm)
    }

    fn iv_len(self) -> usize {
        if self.aead() { 12 } else { 16 }
    }
}

fn invalid(message: &str) -> Error {
    Error::Invalid(message.into())
}

impl std::fmt::Debug for Encrypter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Encrypter").finish_non_exhaustive()
    }
}

impl Encrypter {
    /// An encrypter for `cipher` (`aes-128-cbc`, `aes-256-cbc`, `aes-128-gcm` or `aes-256-gcm`,
    /// Laravel's default is `aes-256-cbc`) with a raw key of the cipher's length.
    pub fn new(key: &[u8], cipher: &str) -> Result<Self> {
        let cipher = Cipher::parse(cipher).ok_or_else(|| invalid("unsupported cipher"))?;
        if key.len() != cipher.key_len() {
            return Err(invalid("incorrect key length for the cipher"));
        }
        Ok(Self {
            key: key.to_vec(),
            previous_keys: Vec::new(),
            cipher,
        })
    }

    /// An encrypter for an `APP_KEY` as Laravel's `.env` holds it, `base64:` prefix and all.
    pub fn from_app_key(app_key: &str, cipher: &str) -> Result<Self> {
        Self::new(&parse_key(app_key)?, cipher)
    }

    /// Keys that `decrypt` also tries, like `APP_PREVIOUS_KEYS`, in the same form as
    /// [`from_app_key`](Self::from_app_key) takes.
    pub fn with_previous_keys<'a>(
        mut self,
        keys: impl IntoIterator<Item = &'a str>,
    ) -> Result<Self> {
        for key in keys {
            let key = parse_key(key)?;
            if key.len() != self.cipher.key_len() {
                return Err(invalid("incorrect key length for the cipher"));
            }
            self.previous_keys.push(key);
        }
        Ok(self)
    }

    /// Whether `hash` signs `serialized` the way `laravel/serializable-closure` does with the
    /// current key: `base64_encode(hash_hmac('sha256', $serialized, $key, true))`.
    pub(crate) fn signs(&self, serialized: &[u8], hash: &[u8]) -> bool {
        let mut mac = Hmac::<Sha256>::new_from_slice(&self.key).expect("HMAC takes any key length");
        mac.update(serialized);
        constant_time_eq(BASE64.encode(mac.finalize().into_bytes()).as_bytes(), hash)
    }

    /// `Crypt::encrypt($value)`: serializes the value, then encrypts it.
    pub fn encrypt(&self, value: &php::Value) -> String {
        self.encrypt_string(&php::serialize(value))
    }

    /// `Crypt::encryptString($value)`.
    pub fn encrypt_string(&self, value: &[u8]) -> String {
        self.encrypt_with_iv(value, &random_bytes(self.cipher.iv_len()))
    }

    fn encrypt_with_iv(&self, value: &[u8], iv: &[u8]) -> String {
        let (ciphertext, tag) = match self.cipher {
            Cipher::Aes128Cbc => (
                cbc::Encryptor::<aes::Aes128>::new_from_slices(&self.key, iv)
                    .expect("key and iv lengths are checked")
                    .encrypt_padded_vec::<Pkcs7>(value),
                Vec::new(),
            ),
            Cipher::Aes256Cbc => (
                cbc::Encryptor::<aes::Aes256>::new_from_slices(&self.key, iv)
                    .expect("key and iv lengths are checked")
                    .encrypt_padded_vec::<Pkcs7>(value),
                Vec::new(),
            ),
            Cipher::Aes128Gcm => gcm_encrypt(
                &Aes128Gcm::new_from_slice(&self.key).expect("key length is checked"),
                iv,
                value,
            ),
            Cipher::Aes256Gcm => gcm_encrypt(
                &Aes256Gcm::new_from_slice(&self.key).expect("key length is checked"),
                iv,
                value,
            ),
        };
        let iv = BASE64.encode(iv);
        let value = BASE64.encode(ciphertext);
        let mac = if self.cipher.aead() {
            String::new()
        } else {
            hash(&iv, &value, &self.key)
        };
        let tag = BASE64.encode(tag);
        // json_encode(['iv', 'value', 'mac', 'tag'], JSON_UNESCAPED_SLASHES): base64 needs no escaping.
        BASE64.encode(format!(
            r#"{{"iv":"{iv}","value":"{value}","mac":"{mac}","tag":"{tag}"}}"#
        ))
    }

    /// `Crypt::decrypt($payload)`: decrypts, then unserializes.
    pub fn decrypt(&self, payload: &str) -> Result<php::Value> {
        Ok(php::unserialize(&self.decrypt_string(payload)?)?)
    }

    /// `Crypt::decryptString($payload)`.
    pub fn decrypt_string(&self, payload: &str) -> Result<Vec<u8>> {
        let bad_payload = || invalid("the payload is invalid");
        let json: serde_json::Value = BASE64
            .decode(payload.trim())
            .ok()
            .and_then(|json| serde_json::from_slice(&json).ok())
            .ok_or_else(bad_payload)?;
        let field = |name| json.get(name).and_then(|v| v.as_str());
        let (Some(iv_b64), Some(value), Some(mac)) = (field("iv"), field("value"), field("mac"))
        else {
            return Err(bad_payload());
        };
        if json
            .get("tag")
            .is_some_and(|t| !t.is_null() && !t.is_string())
        {
            return Err(bad_payload());
        }
        let iv = BASE64.decode(iv_b64).map_err(|_| bad_payload())?;
        if iv.len() != self.cipher.iv_len() {
            return Err(bad_payload());
        }
        let tag = match field("tag").filter(|t| !t.is_empty()) {
            Some(tag) => Some(
                BASE64
                    .decode(tag)
                    .map_err(|_| invalid("could not decrypt the data"))?,
            ),
            None => None,
        };
        let ciphertext = BASE64
            .decode(value)
            .map_err(|_| invalid("could not decrypt the data"))?;
        let keys = std::iter::once(&self.key).chain(&self.previous_keys);

        if !self.cipher.aead() {
            if tag.is_some() {
                return Err(invalid(
                    "unable to use tag because the cipher algorithm does not support AEAD",
                ));
            }
            let key = keys
                .into_iter()
                .find(|key| constant_time_eq(hash(iv_b64, value, key).as_bytes(), mac.as_bytes()))
                .ok_or_else(|| invalid("the MAC is invalid"))?;
            return self
                .cbc_decrypt(key, &iv, &ciphertext)
                .ok_or_else(|| invalid("could not decrypt the data"));
        }

        let tag = tag
            .filter(|t| t.len() == 16)
            .ok_or_else(|| invalid("could not decrypt the data"))?;
        keys.into_iter()
            .find_map(|key| match self.cipher {
                Cipher::Aes128Gcm => gcm_decrypt(
                    &Aes128Gcm::new_from_slice(key).ok()?,
                    &iv,
                    &ciphertext,
                    &tag,
                ),
                _ => gcm_decrypt(
                    &Aes256Gcm::new_from_slice(key).ok()?,
                    &iv,
                    &ciphertext,
                    &tag,
                ),
            })
            .ok_or_else(|| invalid("could not decrypt the data"))
    }

    fn cbc_decrypt(&self, key: &[u8], iv: &[u8], ciphertext: &[u8]) -> Option<Vec<u8>> {
        match self.cipher {
            Cipher::Aes128Cbc => cbc::Decryptor::<aes::Aes128>::new_from_slices(key, iv)
                .ok()?
                .decrypt_padded_vec::<Pkcs7>(ciphertext)
                .ok(),
            _ => cbc::Decryptor::<aes::Aes256>::new_from_slices(key, iv)
                .ok()?
                .decrypt_padded_vec::<Pkcs7>(ciphertext)
                .ok(),
        }
    }
}

fn gcm_encrypt(aead: &impl AeadInOut, iv: &[u8], value: &[u8]) -> (Vec<u8>, Vec<u8>) {
    let mut buffer = value.to_vec();
    let nonce = iv.try_into().expect("iv length is checked");
    let tag = aead
        .encrypt_inout_detached(nonce, b"", buffer.as_mut_slice().into())
        .expect("a value fits GCM's length limit");
    (buffer, tag.to_vec())
}

fn gcm_decrypt(aead: &impl AeadInOut, iv: &[u8], ciphertext: &[u8], tag: &[u8]) -> Option<Vec<u8>> {
    let mut buffer = ciphertext.to_vec();
    aead.decrypt_inout_detached(
        iv.try_into().ok()?,
        b"",
        buffer.as_mut_slice().into(),
        tag.try_into().ok()?,
    )
    .ok()?;
    Some(buffer)
}

/// `hash_hmac('sha256', $iv.$value, $key)`, over the base64 forms.
fn hash(iv: &str, value: &str, key: &[u8]) -> String {
    let mut mac = Hmac::<Sha256>::new_from_slice(key).expect("HMAC takes any key length");
    mac.update(iv.as_bytes());
    mac.update(value.as_bytes());
    mac.finalize()
        .into_bytes()
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}

fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    a.len() == b.len() && a.iter().zip(b).fold(0, |acc, (x, y)| acc | (x ^ y)) == 0
}

fn parse_key(key: &str) -> Result<Vec<u8>> {
    match key.strip_prefix("base64:") {
        Some(encoded) => BASE64
            .decode(encoded)
            .map_err(|_| invalid("the key is not valid base64")),
        None => Ok(key.as_bytes().to_vec()),
    }
}

/// OS randomness through the uuid crate, the only random source among the dependencies. Bytes 6
/// and 8 of a v4 UUID carry its version and variant, so they are skipped.
fn random_bytes(len: usize) -> Vec<u8> {
    let mut out = Vec::with_capacity(len + 14);
    while out.len() < len {
        let uuid = uuid::Uuid::new_v4().into_bytes();
        out.extend(
            uuid.iter()
                .enumerate()
                .filter(|(i, _)| *i != 6 && *i != 8)
                .map(|(_, b)| b),
        );
    }
    out.truncate(len);
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(serde::Deserialize)]
    struct Fixture {
        cipher: String,
        key: String,
        plaintext: String,
        serialized: bool,
        payload: String,
    }

    /// Payloads written by illuminate/encryption, see tests/fixtures/encrypter.php.
    #[test]
    fn decrypts_and_reproduces_laravel_payloads() {
        let fixtures: Vec<Fixture> =
            serde_json::from_str(include_str!("../tests/fixtures/encrypter.json")).unwrap();
        assert!(!fixtures.is_empty());
        for f in fixtures {
            let current = Encrypter::from_app_key(&f.key, &f.cipher).unwrap();
            let other = vec![1u8; current.key.len()];
            let rotated = Encrypter::new(&other, &f.cipher)
                .unwrap()
                .with_previous_keys([f.key.as_str()])
                .unwrap();
            for encrypter in [&current, &rotated] {
                let plaintext = if f.serialized {
                    php::serialize(&encrypter.decrypt(&f.payload).unwrap())
                } else {
                    encrypter.decrypt_string(&f.payload).unwrap()
                };
                let expected = if f.serialized {
                    php::serialize(&php::Value::from(f.plaintext.as_str()))
                } else {
                    f.plaintext.clone().into_bytes()
                };
                assert_eq!(plaintext, expected, "{} {}", f.cipher, f.plaintext);
            }

            // Same IV, same bytes: Laravel and this port write identical payloads.
            let json: serde_json::Value =
                serde_json::from_slice(&BASE64.decode(&f.payload).unwrap()).unwrap();
            let iv = BASE64.decode(json["iv"].as_str().unwrap()).unwrap();
            let again = current.encrypt_with_iv(
                &if f.serialized {
                    php::serialize(&php::Value::from(f.plaintext.as_str()))
                } else {
                    f.plaintext.clone().into_bytes()
                },
                &iv,
            );
            assert_eq!(again, f.payload, "{}", f.cipher);
        }
    }

    #[test]
    fn rejects_tampering_and_wrong_keys() {
        for cipher in ["aes-128-cbc", "aes-256-cbc", "aes-128-gcm", "aes-256-gcm"] {
            let key = vec![7u8; Cipher::parse(cipher).unwrap().key_len()];
            let e = Encrypter::new(&key, cipher).unwrap();
            let payload = e.encrypt_string(b"secret");
            assert_eq!(e.decrypt_string(&payload).unwrap(), b"secret");

            let other = Encrypter::new(&vec![8u8; key.len()], cipher).unwrap();
            assert!(other.decrypt_string(&payload).is_err());

            let mut json: serde_json::Value =
                serde_json::from_slice(&BASE64.decode(&payload).unwrap()).unwrap();
            json["value"] = BASE64.encode(b"0123456789abcdef").into();
            assert!(e.decrypt_string(&BASE64.encode(json.to_string())).is_err());
        }
        assert!(Encrypter::new(&[0; 16], "aes-256-cbc").is_err());
        assert!(Encrypter::new(&[0; 16], "des").is_err());
    }
}
