//! OpenSSL-backed NIST key exchange with TLS-compatible public points.

use ossl::derive::EcdhDerive;
use ossl::pkey::{EvpPkey, EvpPkeyType, PkeyData};
use rustls::crypto::{ActiveKeyExchange, SharedSecret, SupportedKxGroup};
use rustls::{Error, NamedGroup, PeerMisbehaved};

const MAX_SHARED_SECRET_SIZE: usize = 128;

#[derive(Debug)]
pub struct UncompressedEcKxGroup(pub NamedGroup);

fn coordinate_len(group: NamedGroup) -> Option<usize> {
    match group {
        NamedGroup::secp256r1 => Some(32),
        NamedGroup::secp384r1 => Some(48),
        NamedGroup::secp521r1 => Some(66),
        _ => None,
    }
}

fn uncompressed_point(group: NamedGroup, key: &EvpPkey, point: Vec<u8>) -> Result<Vec<u8>, Error> {
    let len = coordinate_len(group).ok_or_else(|| Error::General("Unsupported NIST key-exchange group".into()))?;

    if point.first() == Some(&0x04) && point.len() == 1 + 2 * len {
        return Ok(point);
    }

    let x_buffer = [0xff; 128];
    let y_buffer = [0xff; 128];
    let mut params = {
        let mut builder = ossl::OsslParamBuilder::with_capacity(2);
        builder
            .add_bn(c"qx", &x_buffer)
            .and_then(|()| builder.add_bn(c"qy", &y_buffer))
            .map_err(|_| Error::General("Failed to request key-exchange coordinates".into()))?;
        builder.finalize()
    };

    key.get_params(&mut params)
        .map_err(|_| Error::General("Failed to read key-exchange coordinates".into()))?;
    let x = params
        .get_bn(c"qx")
        .map_err(|_| Error::General("Failed to decode key-exchange x coordinate".into()))?;
    let y = params
        .get_bn(c"qy")
        .map_err(|_| Error::General("Failed to decode key-exchange y coordinate".into()))?;

    if x.len() > len || y.len() > len {
        return Err(Error::General("Key-exchange point is too large".into()));
    }

    let mut encoded = vec![0u8; 1 + 2 * len];
    encoded[0] = 0x04;
    encoded[1 + len - x.len()..1 + len].copy_from_slice(&x);
    encoded[1 + 2 * len - y.len()..].copy_from_slice(&y);
    Ok(encoded)
}

impl SupportedKxGroup for UncompressedEcKxGroup {
    fn start(&self) -> Result<Box<dyn ActiveKeyExchange>, Error> {
        let key_type = match self.0 {
            NamedGroup::secp256r1 => EvpPkeyType::P256,
            NamedGroup::secp384r1 => EvpPkeyType::P384,
            NamedGroup::secp521r1 => EvpPkeyType::P521,
            _ => return Err(Error::General("Unsupported NIST key-exchange group".into())),
        };

        let privkey = EvpPkey::generate(rustls_ossl::osslctx(), key_type)
            .map_err(|_| Error::General("Failed to generate key-exchange key".into()))?;
        let pubkey = match privkey.export_public() {
            Ok(PkeyData::Ecc(ecc)) => ecc.pubkey.clone(),
            _ => None,
        }
        .ok_or_else(|| Error::General("Failed to get key-exchange public key".into()))?;
        let pubkey = uncompressed_point(self.0, &privkey, pubkey)?;

        Ok(Box::new(UncompressedEcKeyExchange {
            group: self.0,
            privkey,
            pubkey,
        }))
    }

    fn name(&self) -> NamedGroup {
        self.0
    }

    fn fips(&self) -> bool {
        if !rustls_ossl::fips() {
            return false;
        }

        let key_type = match self.0 {
            NamedGroup::secp256r1 => EvpPkeyType::P256,
            NamedGroup::secp384r1 => EvpPkeyType::P384,
            NamedGroup::secp521r1 => EvpPkeyType::P521,
            _ => return false,
        };
        EvpPkey::available(rustls_ossl::osslctx(), key_type)
    }
}

pub struct UncompressedEcKeyExchange {
    group: NamedGroup,
    privkey: EvpPkey,
    pubkey: Vec<u8>,
}

impl ActiveKeyExchange for UncompressedEcKeyExchange {
    fn complete(mut self: Box<Self>, peer: &[u8]) -> Result<SharedSecret, Error> {
        let coordinate_len =
            coordinate_len(self.group).ok_or_else(|| Error::General("Unsupported NIST key-exchange group".into()))?;
        if peer.first() != Some(&0x04) || peer.len() != 1 + 2 * coordinate_len {
            return Err(Error::PeerMisbehaved(PeerMisbehaved::InvalidKeyShare));
        }

        let mut peer_key = self
            .privkey
            .make_peer(rustls_ossl::osslctx(), peer)
            .map_err(|_| Error::PeerMisbehaved(PeerMisbehaved::InvalidKeyShare))?;
        let mut derive = EcdhDerive::new(rustls_ossl::osslctx(), &mut self.privkey)
            .map_err(|_| Error::PeerMisbehaved(PeerMisbehaved::InvalidKeyShare))?;
        let mut secret = [0u8; MAX_SHARED_SECRET_SIZE];
        let len = derive
            .derive(&mut peer_key, &mut secret)
            .map_err(|_| Error::PeerMisbehaved(PeerMisbehaved::InvalidKeyShare))?;

        Ok(SharedSecret::from(&secret[..len]))
    }

    fn pub_key(&self) -> &[u8] {
        &self.pubkey
    }

    fn group(&self) -> NamedGroup {
        self.group
    }
}

pub static SECP256R1: UncompressedEcKxGroup = UncompressedEcKxGroup(NamedGroup::secp256r1);
pub static SECP384R1: UncompressedEcKxGroup = UncompressedEcKxGroup(NamedGroup::secp384r1);
pub static SECP521R1: UncompressedEcKxGroup = UncompressedEcKxGroup(NamedGroup::secp521r1);

pub fn supported_fips_kx_groups() -> Vec<&'static dyn SupportedKxGroup> {
    [
        (&SECP256R1 as &dyn SupportedKxGroup, EvpPkeyType::P256),
        (&SECP384R1, EvpPkeyType::P384),
        (&SECP521R1, EvpPkeyType::P521),
    ]
    .into_iter()
    .filter(|(group, key_type)| {
        let _ = group;
        EvpPkey::available(rustls_ossl::osslctx(), key_type.clone())
    })
    .map(|(group, _)| group)
    .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn nist_public_points_are_uncompressed() {
        for (group, coordinate_len) in [
            (&SECP256R1 as &dyn SupportedKxGroup, 32),
            (&SECP384R1, 48),
            (&SECP521R1, 66),
        ] {
            let exchange = group.start().expect("key exchange should start");
            assert_eq!(exchange.pub_key().first(), Some(&0x04));
            assert_eq!(exchange.pub_key().len(), 1 + 2 * coordinate_len);
        }
    }

    #[test]
    fn nist_key_exchange_round_trips() {
        for group in [&SECP256R1, &SECP384R1, &SECP521R1] {
            let alice = group.start().expect("alice key exchange should start");
            let bob = group.start().expect("bob key exchange should start");
            let alice_public_key = alice.pub_key().to_vec();

            let alice_secret = alice
                .complete(bob.pub_key())
                .expect("alice should derive shared secret");
            let bob_secret = bob
                .complete(&alice_public_key)
                .expect("bob should derive shared secret");

            assert_eq!(alice_secret.secret_bytes(), bob_secret.secret_bytes());
        }
    }

    #[test]
    fn invalid_peer_point_is_rejected() {
        let exchange = SECP256R1.start().expect("key exchange should start");
        let error = exchange
            .complete(&[0x02; 33])
            .err()
            .expect("compressed peer point should be rejected");
        assert!(matches!(error, Error::PeerMisbehaved(_)), "{error}");
    }
}
