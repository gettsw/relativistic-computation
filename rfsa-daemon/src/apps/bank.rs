//! The bank ledger: accounts fixed at startup, and deposit / withdraw / withdraw_if (withdraw only
//! if the balance covers it). Of concurrent withdraw_ifs on the same funds, canonical order picks
//! the same winners on every replica.
use std::collections::BTreeMap;
use std::io;

use serde::{Deserialize, Serialize};

use crate::sm::StateMachine;

pub type Balances = BTreeMap<String, i64>;

const MAX_AMT: i64 = 1_000_000_000_000;

#[derive(Clone, Default, Serialize, Deserialize)]
#[serde(transparent)]
pub struct BankLedger(pub Balances);

/// Cross-shard destination for a debit: credit `acct` on one of the destination shard's `to` peers.
#[derive(Clone, Serialize, Deserialize)]
pub struct XShardTarget {
    pub to: Vec<String>,
    pub acct: String,
}

/// {"op": "deposit" | "withdraw" | "withdraw_if", "acct": NAME, "amt": N, ["xshard": ...], ["tx_id": ...]}
#[derive(Clone, Serialize, Deserialize)]
pub struct BankOp {
    pub op: Kind,
    pub acct: String,
    pub amt: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub xshard: Option<XShardTarget>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tx_id: Option<String>,
}

#[derive(Clone, Copy, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Kind {
    Deposit,
    Withdraw,
    WithdrawIf,
}

impl StateMachine for BankLedger {
    type Operation = BankOp;
    type Error = io::Error;

    fn check(&self, op: &BankOp) -> io::Result<()> {
        if !self.0.contains_key(&op.acct) {
            return Err(io::Error::other(format!("unknown account {:?}", op.acct)));
        }
        if !(0..=MAX_AMT).contains(&op.amt) {
            return Err(io::Error::other(format!("amt must be 0..={MAX_AMT}")));
        }
        if let Some(x) = &op.xshard {
            if !matches!(op.op, Kind::WithdrawIf | Kind::Withdraw) {
                return Err(io::Error::other("xshard requires withdraw or withdraw_if"));
            }
            if x.to.is_empty() || x.acct.is_empty() {
                return Err(io::Error::other("xshard needs destination peers and acct"));
            }
        }
        Ok(())
    }

    fn apply(&mut self, op: &BankOp) -> io::Result<()> {
        self.check(op)?;
        let b = self.0.get_mut(&op.acct).unwrap();
        let overflow = || io::Error::other("balance overflow");
        match op.op {
            Kind::Deposit => *b = b.checked_add(op.amt).ok_or_else(overflow)?,
            Kind::Withdraw => *b = b.checked_sub(op.amt).ok_or_else(overflow)?,
            Kind::WithdrawIf if *b >= op.amt => *b -= op.amt,
            Kind::WithdrawIf => return Err(io::Error::other("not enough funds")), // a no-op, reported
        }
        Ok(())
    }

    /// The simulator's cost model, which contract_golden.json pins: 16 bytes per account.
    fn wire_size(&self) -> usize {
        16 * self.0.len()
    }

    fn is_monotonic(&self, op: &BankOp) -> bool {
        matches!(op.op, Kind::Deposit)
    }

    fn partition_key(&self, op: &BankOp) -> Option<String> {
        Some(op.acct.clone())
    }

    fn xshard_target(&self, op: &BankOp) -> Option<(Vec<String>, serde_json::Value)> {
        let x = op.xshard.as_ref()?;
        Some((x.to.clone(), serde_json::json!({"op": "deposit", "acct": x.acct, "amt": op.amt})))
    }

    fn dedup_id<'a>(&self, op: &'a BankOp) -> Option<&'a str> {
        op.tx_id.as_deref()
    }
}
