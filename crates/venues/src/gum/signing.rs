//! Gum's signed order actions. A wallet signs the action's binary form, not
//! the JSON that carries it: the API rebuilds the same bytes from the JSON
//! fields, and Jupnet executes them.
//!
//! The bytes are the recent blockhash, Gum's program ID, the one signer, and
//! the instruction: a tag and its Borsh fields. The tests pin them against the
//! vectors in Gum's own SDK (`rust/tests/signing_parity.rs`).

use crate::solana::{Pubkey, Signature, SolanaSigner, encode_short_vec_len};
use monte_core::Side;

/// Gum's program, `jtxQHH3ysuWRETjaynai3jowPztq2LBJApVFcEv4Wmg`.
const PROGRAM_ID: [u8; 32] = [
    0x0a, 0xfd, 0x23, 0xd1, 0x13, 0x4d, 0x8b, 0x39, 0x51, 0x3c, 0x49, 0xc6, 0x77, 0x20, 0xab, 0xbf,
    0xfa, 0x8a, 0xdd, 0xf5, 0x0e, 0xb7, 0x83, 0xa8, 0x90, 0xba, 0xb5, 0xfb, 0x64, 0x73, 0xbe, 0xdb,
];

const PLACE: u8 = 3;
const CANCEL: u8 = 4;
const CANCEL_ALL: u8 = 5;

/// How long an order may stay on the book.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Lifetime {
    /// Until it is canceled.
    GoodTilCanceled,
    /// The chain removes it this many seconds after it lands. Never zero,
    /// which the chain reads as good til canceled.
    Seconds(u32),
    ImmediateOrCancel,
}

#[derive(Clone, Copy, Debug)]
pub(super) struct Place<'a> {
    pub subaccount_id: u8,
    pub symbol: &'a str,
    pub price_lots: u64,
    pub base_lots: u64,
    pub side: Side,
    pub post_only: bool,
    pub lifetime: Lifetime,
    pub client_order_id: u64,
}

/// `None` is one zero byte, and the venue never takes a zero ID.
fn client_id(out: &mut Vec<u8>, id: u64) {
    out.push(1);
    out.extend_from_slice(&id.to_le_bytes());
}

fn market(tag: u8, subaccount_id: u8, symbol: &str) -> Vec<u8> {
    let mut out = Vec::with_capacity(64 + symbol.len());
    out.push(tag);
    out.push(subaccount_id);
    out.extend_from_slice(&(symbol.len() as u32).to_le_bytes());
    out.extend_from_slice(symbol.as_bytes());
    out
}

pub(super) fn place(order: &Place<'_>) -> Vec<u8> {
    let mut out = market(PLACE, order.subaccount_id, order.symbol);
    out.extend_from_slice(&order.price_lots.to_le_bytes());
    out.extend_from_slice(&order.base_lots.to_le_bytes());
    out.push(match order.side {
        Side::Buy => 0,
        Side::Sell => 1,
    });
    // Limit is 0, market is 1 and post-only is 2.
    out.push(if order.post_only { 2 } else { 0 });
    out.push(0); // Never reduce-only.
    match order.lifetime {
        Lifetime::GoodTilCanceled => out.extend_from_slice(&[0; 5]),
        Lifetime::Seconds(seconds) => {
            out.push(0);
            out.extend_from_slice(&seconds.to_le_bytes());
        }
        Lifetime::ImmediateOrCancel => out.push(1),
    }
    client_id(&mut out, order.client_order_id);
    out
}

/// Cancel by the ID we gave the order, so a cancel never waits for Gum's own.
pub(super) fn cancel(subaccount_id: u8, symbol: &str, client_order_id: u64) -> Vec<u8> {
    let mut out = market(CANCEL, subaccount_id, symbol);
    out.push(0); // No `order_id`.
    client_id(&mut out, client_order_id);
    out
}

/// Cancel every order of the subaccount in one market.
pub(super) fn cancel_all(subaccount_id: u8, symbol: &str) -> Vec<u8> {
    market(CANCEL_ALL, subaccount_id, symbol)
}

fn message(signer: &Pubkey, blockhash: &Pubkey, data: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(100 + data.len());
    out.extend_from_slice(blockhash.as_bytes());
    out.extend_from_slice(&PROGRAM_ID);
    encode_short_vec_len(1, &mut out).expect("short");
    out.extend_from_slice(signer.as_bytes());
    encode_short_vec_len(data.len(), &mut out).expect("short");
    out.extend_from_slice(data);
    out
}

/// Sign instruction `data` so it can land while `blockhash` is recent. A
/// blockhash is 32 bytes in base58, as an address is.
pub(super) fn sign(signer: &SolanaSigner, blockhash: &Pubkey, data: &[u8]) -> Signature {
    signer.sign(&message(&signer.pubkey(), blockhash, data))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The SDK's vectors sign with key bytes `07` and blockhash bytes `09`.
    fn hex_message(data: &[u8]) -> String {
        hex::encode(message(&Pubkey([7; 32]), &Pubkey([9; 32]), data))
    }

    fn expected(data: &str) -> String {
        format!(
            "{}0afd23d1134d8b39513c49c67720abbffa8addf50eb783a890bab5fb6473bedb01{}{:02x}{data}",
            "09".repeat(32),
            "07".repeat(32),
            data.len() / 2,
        )
    }

    fn order() -> Place<'static> {
        Place {
            subaccount_id: 1,
            symbol: "SOL",
            price_lots: 1002,
            base_lots: 1500,
            side: Side::Buy,
            post_only: false,
            lifetime: Lifetime::GoodTilCanceled,
            client_order_id: 42,
        }
    }

    #[test]
    fn actions_match_the_sdk_vectors() {
        assert_eq!(
            hex_message(&place(&order())),
            expected(
                "030103000000534f4cea03000000000000dc050000000000000000000000000000012a00000000000000"
            )
        );
        assert_eq!(
            hex_message(&cancel_all(0, "SOL")),
            expected("050003000000534f4c")
        );
    }

    /// The SDK's cancel vector names the order by both IDs on an isolated
    /// account, so it differs from ours in the tag and the first ID only.
    #[test]
    fn cancels_by_client_order_id_alone() {
        assert_eq!(
            hex::encode(cancel(2, "BTC", 43)),
            "040203000000425443\
             00\
             012b00000000000000"
        );
    }

    #[test]
    fn encodes_side_order_type_and_lifetime() {
        let tail = |order: Place<'_>| hex::encode(&place(&order)[9 + 16..]);
        let id = "012a00000000000000";
        assert_eq!(tail(order()), format!("0000000000000000{id}"));
        assert_eq!(
            tail(Place {
                side: Side::Sell,
                post_only: true,
                lifetime: Lifetime::Seconds(258),
                ..order()
            }),
            format!("0102000002010000{id}")
        );
        assert_eq!(
            tail(Place {
                lifetime: Lifetime::ImmediateOrCancel,
                ..order()
            }),
            format!("00000001{id}")
        );
    }

    #[test]
    fn signature_verifies_against_the_message() {
        use ed25519_dalek::Verifier as _;
        let signer = SolanaSigner::from_seed([7; 32]);
        let blockhash = Pubkey([9; 32]);
        let data = place(&order());
        let signature = sign(&signer, &blockhash, &data);
        ed25519_dalek::VerifyingKey::from_bytes(signer.pubkey().as_bytes())
            .unwrap()
            .verify(
                &message(&signer.pubkey(), &blockhash, &data),
                &ed25519_dalek::Signature::from_bytes(signature.as_bytes()),
            )
            .unwrap();
    }
}
