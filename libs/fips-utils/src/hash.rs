//! SHA-256 and HMAC-SHA-256 computed through OpenSSL's EVP interface.
//!
//! Both bind the library context that `rustls-ossl` owns, the same one TLS
//! uses, so on a FIPS host these run inside the validated provider rather
//! than a statically linked Rust implementation. `osslctx()` creates that
//! context on first use and loads the default OpenSSL configuration into it,
//! so callers need no initialization of their own and no particular ordering
//! against [`crate::install_crypto_provider`].

use anyhow::{Context, Result};
use ossl::OsslSecret;
use ossl::digest::{DigestAlg, OsslDigest};
use ossl::mac::{MacAlg, OsslMac};

pub fn sha256(data: &[u8]) -> Result<Vec<u8>> {
    let mut digest = OsslDigest::new(rustls_ossl::osslctx(), DigestAlg::Sha2_256, None)
        .context("failed to create a SHA-256 context")?;
    digest.update(data).context("SHA-256 update failed")?;

    let mut out = vec![0u8; digest.size()];
    let len = digest.finalize(&mut out).context("SHA-256 finalization failed")?;
    out.truncate(len);
    Ok(out)
}

pub fn hmac_sha256(key: &[u8], data: &[u8]) -> Result<Vec<u8>> {
    let mut mac = OsslMac::new(
        rustls_ossl::osslctx(),
        MacAlg::HmacSha2_256,
        OsslSecret::from_slice(key),
    )
    .context("failed to create an HMAC-SHA-256 context")?;
    mac.update(data).context("HMAC-SHA-256 update failed")?;

    let mut out = vec![0u8; mac.size()];
    let len = mac.finalize(&mut out).context("HMAC-SHA-256 finalization failed")?;
    out.truncate(len);
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn to_hex(bytes: &[u8]) -> String {
        bytes.iter().map(|b| format!("{b:02x}")).collect()
    }

    #[test]
    fn sha256_matches_known_answers() {
        assert_eq!(
            to_hex(&sha256(b"").unwrap()),
            "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
        );
        assert_eq!(
            to_hex(&sha256(b"abc").unwrap()),
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );
    }

    /// RFC 4231 test case 1.
    #[test]
    fn hmac_sha256_matches_rfc4231_case_1() {
        let key = [0x0b; 20];
        assert_eq!(
            to_hex(&hmac_sha256(&key, b"Hi There").unwrap()),
            "b0344c61d8db38535ca8afceaf0bf12b881dc200c9833da726e9376c2e32cff7"
        );
    }

    /// RFC 4231 test case 2, which uses a key shorter than the block size.
    #[test]
    fn hmac_sha256_matches_rfc4231_case_2() {
        assert_eq!(
            to_hex(&hmac_sha256(b"Jefe", b"what do ya want for nothing?").unwrap()),
            "5bdcc146bf60754e6a042426089575c75a003f089d2739839dec58b964ec3843"
        );
    }

    /// RFC 4231 test case 3, where the key is exactly the block size.
    #[test]
    fn hmac_sha256_matches_rfc4231_case_3() {
        let key = [0xaa; 20];
        let data = [0xdd; 50];
        assert_eq!(
            to_hex(&hmac_sha256(&key, &data).unwrap()),
            "773ea91e36800e46854db8ebd09181a72959098b3ef8c122d9635514ced565fe"
        );
    }

    /// Keys longer than the 64-byte block get hashed down first; this pins
    /// that path, which is the one a long AWS secret key would take.
    #[test]
    fn hmac_sha256_matches_rfc4231_case_6() {
        let key = [0xaa; 131];
        assert_eq!(
            to_hex(&hmac_sha256(&key, b"Test Using Larger Than Block-Size Key - Hash Key First").unwrap()),
            "60e431591ee0b67f0d8a26aacbf5b77f8e0bc6213728c5140546040f0ee37f54"
        );
    }
}
