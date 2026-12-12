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

/// {"op": "deposit" | "withdraw" | "withdraw_if", "acct": NAME, "amt": N}
#[derive(Clone, Serialize, Deserialize)]
pub struct BankOp {
    pub op: Kind,
    pub acct: String,
    pub amt: i64,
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
}
