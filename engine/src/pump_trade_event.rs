//! Strict decoder for Pump.fun TradeEvent CPI payloads.
//! This is an observation decoder only; decoded events never authorize PAPER fills.
use std::fmt;

pub const EVENT_IX_TAG: [u8; 8] = [0xE4, 0x45, 0xA5, 0x2E, 0x51, 0xCB, 0x9A, 0x1D];
pub const TRADE_EVENT_DISCRIMINATOR: [u8; 8] = [189, 219, 127, 211, 78, 230, 97, 238];
pub const CORE_LEN: usize = 217;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PumpTradeEvent {
    pub mint: [u8; 32],
    pub sol_amount: u64,
    pub token_amount: u64,
    pub is_buy: bool,
    pub user: [u8; 32],
    pub timestamp: i64,
    pub virtual_sol_reserves: u64,
    pub virtual_token_reserves: u64,
    pub real_sol_reserves: u64,
    pub real_token_reserves: u64,
    pub fee_recipient: [u8; 32],
    pub fee_basis_points: u64,
    pub fee: u64,
    pub creator: [u8; 32],
    pub creator_fee_basis_points: u64,
    pub creator_fee: u64,
    /// Optional IDL tail is retained as opaque bytes until its version is decoded.
    pub opaque_tail: Vec<u8>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DecodeError { NotEventCpi, NotTradeEvent, Truncated, InvalidBoolean, FeeOutOfRange }

impl fmt::Display for DecodeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result { write!(f, "{self:?}") }
}
impl std::error::Error for DecodeError {}

struct Cursor<'a> { bytes: &'a [u8], offset: usize }
impl<'a> Cursor<'a> {
    fn take<const N: usize>(&mut self) -> Result<[u8; N], DecodeError> {
        let end = self.offset.checked_add(N).ok_or(DecodeError::Truncated)?;
        let slice = self.bytes.get(self.offset..end).ok_or(DecodeError::Truncated)?;
        self.offset = end;
        slice.try_into().map_err(|_| DecodeError::Truncated)
    }
    fn u64(&mut self) -> Result<u64, DecodeError> { Ok(u64::from_le_bytes(self.take()?)) }
    fn i64(&mut self) -> Result<i64, DecodeError> { Ok(i64::from_le_bytes(self.take()?)) }
}

impl PumpTradeEvent {
    /// Decode an Anchor emit-CPI instruction. The outer instruction is not accepted.
    pub fn decode_cpi(data: &[u8]) -> Result<Self, DecodeError> {
        if data.len() < 16 { return Err(DecodeError::Truncated); }
        if data[..8] != EVENT_IX_TAG { return Err(DecodeError::NotEventCpi); }
        if data[8..16] != TRADE_EVENT_DISCRIMINATOR { return Err(DecodeError::NotTradeEvent); }
        Self::decode_payload(&data[16..])
    }

    /// Decode the stable 217-byte core and retain any future IDL tail without interpretation.
    pub fn decode_payload(payload: &[u8]) -> Result<Self, DecodeError> {
        if payload.len() < CORE_LEN { return Err(DecodeError::Truncated); }
        let mut c = Cursor { bytes: payload, offset: 0 };
        let mint = c.take()?;
        let sol_amount = c.u64()?;
        let token_amount = c.u64()?;
        let is_buy = match c.take::<1>()?[0] { 0 => false, 1 => true, _ => return Err(DecodeError::InvalidBoolean) };
        let user = c.take()?;
        let timestamp = c.i64()?;
        let virtual_sol_reserves = c.u64()?;
        let virtual_token_reserves = c.u64()?;
        let real_sol_reserves = c.u64()?;
        let real_token_reserves = c.u64()?;
        let fee_recipient = c.take()?;
        let fee_basis_points = c.u64()?;
        let fee = c.u64()?;
        let creator = c.take()?;
        let creator_fee_basis_points = c.u64()?;
        let creator_fee = c.u64()?;
        if fee_basis_points > 10_000 || creator_fee_basis_points > 10_000 {
            return Err(DecodeError::FeeOutOfRange);
        }
        Ok(Self {
            mint, sol_amount, token_amount, is_buy, user, timestamp,
            virtual_sol_reserves, virtual_token_reserves, real_sol_reserves,
            real_token_reserves, fee_recipient, fee_basis_points, fee, creator,
            creator_fee_basis_points, creator_fee, opaque_tail: payload[CORE_LEN..].to_vec(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn payload() -> Vec<u8> {
        let mut p = vec![1u8; 32];
        p.extend_from_slice(&100u64.to_le_bytes());
        p.extend_from_slice(&200u64.to_le_bytes());
        p.push(1);
        p.extend_from_slice(&[2u8; 32]);
        p.extend_from_slice(&1_765_000_000i64.to_le_bytes());
        for v in [1_000u64, 2_000, 300, 1_500] { p.extend_from_slice(&v.to_le_bytes()); }
        p.extend_from_slice(&[3u8; 32]);
        p.extend_from_slice(&95u64.to_le_bytes());
        p.extend_from_slice(&9u64.to_le_bytes());
        p.extend_from_slice(&[4u8; 32]);
        p.extend_from_slice(&30u64.to_le_bytes());
        p.extend_from_slice(&3u64.to_le_bytes());
        assert_eq!(p.len(), CORE_LEN);
        p
    }
    #[test] fn decodes_core_and_preserves_future_tail() {
        let mut p = payload(); p.extend_from_slice(&[9,8,7]);
        let e = PumpTradeEvent::decode_payload(&p).unwrap();
        assert_eq!(e.sol_amount, 100); assert_eq!(e.fee_basis_points, 95);
        assert_eq!(e.creator_fee_basis_points, 30); assert_eq!(e.opaque_tail, vec![9,8,7]);
    }
    #[test] fn validates_discriminator_and_boolean() {
        let mut data = EVENT_IX_TAG.to_vec(); data.extend_from_slice(&TRADE_EVENT_DISCRIMINATOR); data.extend(payload());
        assert!(PumpTradeEvent::decode_cpi(&data).is_ok());
        data[8] ^= 1; assert_eq!(PumpTradeEvent::decode_cpi(&data), Err(DecodeError::NotTradeEvent));
        let mut bad = payload(); bad[48] = 2;
        assert_eq!(PumpTradeEvent::decode_payload(&bad), Err(DecodeError::InvalidBoolean));
    }
    #[test] fn rejects_truncated_payload() { assert_eq!(PumpTradeEvent::decode_payload(&payload()[..216]), Err(DecodeError::Truncated)); }
}
