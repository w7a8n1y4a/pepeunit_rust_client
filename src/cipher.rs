use base64::{Engine, engine::general_purpose::STANDARD};
use openssl::{rand::rand_bytes, symm};

use crate::{Error, Result};

pub struct AesGcmCipher;

impl AesGcmCipher {
    const NONCE_BYTES: usize = 12;
    const TAG_BYTES: usize = 16;

    pub fn encode(data: &str, key: &str) -> Result<String> {
        let (key, cipher) = Self::key(key)?;
        let mut nonce = [0; Self::NONCE_BYTES];
        let mut tag = [0; Self::TAG_BYTES];
        rand_bytes(&mut nonce)?;
        let mut encrypted =
            symm::encrypt_aead(cipher, &key, Some(&nonce), b"", data.as_bytes(), &mut tag)?;
        encrypted.extend_from_slice(&tag);
        Ok(format!(
            "{}.{}",
            STANDARD.encode(nonce),
            STANDARD.encode(encrypted)
        ))
    }

    pub fn decode(data: &str, key: &str) -> Result<String> {
        let (key, cipher) = Self::key(key)?;
        let (nonce, encrypted) = data
            .split_once('.')
            .ok_or(Error::Cipher("Expected base64(nonce).base64(ciphertext)"))?;
        let nonce = STANDARD
            .decode(nonce)
            .map_err(|_| Error::Cipher("Invalid nonce"))?;
        let encrypted = STANDARD
            .decode(encrypted)
            .map_err(|_| Error::Cipher("Invalid ciphertext"))?;
        if nonce.len() != Self::NONCE_BYTES || encrypted.len() < Self::TAG_BYTES {
            return Err(Error::Cipher("Invalid nonce or ciphertext length"));
        }
        let (ciphertext, tag) = encrypted.split_at(encrypted.len() - Self::TAG_BYTES);
        let plaintext = symm::decrypt_aead(cipher, &key, Some(&nonce), b"", ciphertext, tag)
            .map_err(|_| Error::Cipher("Ciphertext authentication failed"))?;
        Ok(std::str::from_utf8(&plaintext)?.to_owned())
    }

    fn key(encoded: &str) -> Result<(Vec<u8>, symm::Cipher)> {
        let key = STANDARD
            .decode(encoded)
            .map_err(|_| Error::Cipher("Invalid base64 key"))?;
        let cipher = match key.len() {
            16 => symm::Cipher::aes_128_gcm(),
            24 => symm::Cipher::aes_192_gcm(),
            32 => symm::Cipher::aes_256_gcm(),
            _ => return Err(Error::Cipher("The key must contain 16, 24 or 32 bytes")),
        };
        Ok((key, cipher))
    }
}
