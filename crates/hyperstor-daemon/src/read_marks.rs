//! Reads a primary served in transactions (D446; 32-kv-transactions.md
//! §35.4): per range object, the highest start timestamp read (its read
//! mark), so that a one-operation commit can assert that no read at its
//! timestamp or later was served.
//!
//! Kept in memory per PG, for the PG's epoch: a restart, or a new epoch
//! (another primary may have served reads meanwhile), starts afresh. Each
//! object's marks start unknown, with a token drawn for it; they are known
//! from the first commit that carries the token, whose timestamp the
//! client took after this primary refused it, so above every read served
//! elsewhere before. A range that takes in another's rows (a merge,
//! 25-kv-ranges.md §28.5) forgets its marks ([`ReadMarks::forget`]): the
//! other range's reads are not among them. A range a split makes is a new
//! object, unknown already.

use hyperstor_engine::ObjKey;
use std::collections::HashMap;

/// One object's marks.
struct Marks {
    token: u64,
    known: bool,
    mark: u64,
}

/// One PG's objects, for one epoch.
struct PgMarks {
    epoch: u64,
    objects: HashMap<ObjKey, Marks>,
}

#[derive(Default)]
pub(crate) struct ReadMarks {
    pgs: HashMap<(u32, u32), PgMarks>,
}

impl ReadMarks {
    fn object(&mut self, key: &ObjKey, epoch: u64, draw: impl FnOnce() -> u64) -> &mut Marks {
        let p = self
            .pgs
            .entry((key.pool, key.pg))
            .or_insert_with(|| PgMarks {
                epoch,
                objects: HashMap::new(),
            });
        if p.epoch != epoch {
            *p = PgMarks {
                epoch,
                objects: HashMap::new(),
            };
        }
        p.objects.entry(key.clone()).or_insert_with(|| Marks {
            // 0 means none.
            token: draw().max(1),
            known: false,
            mark: 0,
        })
    }

    /// A read of `key` at `ts`, served now in PG epoch `epoch`.
    pub fn read(&mut self, key: &ObjKey, epoch: u64, ts: u64, draw: impl FnOnce() -> u64) {
        let m = self.object(key, epoch, draw);
        m.mark = m.mark.max(ts);
    }

    /// Whether a commit at `ts` may apply to `key`: every read served was
    /// below `ts`, and the marks are known (or become so with `token`).
    /// Else the token to send with the next timestamp.
    pub fn check(
        &mut self,
        key: &ObjKey,
        epoch: u64,
        ts: u64,
        token: u64,
        draw: impl FnOnce() -> u64,
    ) -> Result<(), u64> {
        let m = self.object(key, epoch, draw);
        if !m.known {
            if token != m.token {
                return Err(m.token);
            }
            m.known = true;
        }
        if m.mark >= ts {
            return Err(m.token);
        }
        Ok(())
    }

    /// `key`'s marks become unknown, with a new token: it takes in rows
    /// whose reads another object served.
    pub fn forget(&mut self, key: &ObjKey, epoch: u64, draw: impl Fn() -> u64) {
        let m = self.object(key, epoch, &draw);
        m.known = false;
        m.token = draw().max(1);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn key(n: u8) -> ObjKey {
        ObjKey::new(1, 2, hyperstor_engine::Namespace::Kv, vec![n], 0)
    }

    #[test]
    fn a_commit_needs_the_token_then_a_timestamp_above_every_read() {
        let mut m = ReadMarks::default();
        let draw = || 77;
        // Unknown at first: the token comes back.
        assert_eq!(m.check(&key(1), 5, 100, 0, draw), Err(77));
        m.read(&key(1), 5, 150, draw);
        // With the token: known from now on, and above the mark only.
        assert_eq!(m.check(&key(1), 5, 150, 77, draw), Err(77));
        assert_eq!(m.check(&key(1), 5, 151, 0, draw), Ok(()));
        // Each object has its own token.
        assert_eq!(m.check(&key(2), 5, 10, 77, || 80), Err(80));
        assert_eq!(m.check(&key(2), 5, 10, 80, draw), Ok(()));
        // Forgotten: unknown again, under a new token.
        m.forget(&key(1), 5, || 81);
        assert_eq!(m.check(&key(1), 5, 200, 77, draw), Err(81));
        assert_eq!(m.check(&key(1), 5, 200, 81, draw), Ok(()));
        // A new epoch starts afresh.
        assert_eq!(m.check(&key(2), 6, 200, 80, || 78), Err(78));
        assert_eq!(m.check(&key(2), 6, 200, 78, || 79), Ok(()));
        // A token of 0 is never drawn: it means none.
        let other = ObjKey::new(1, 3, hyperstor_engine::Namespace::Kv, vec![1], 0);
        assert_eq!(m.check(&other, 1, 1, 0, || 0), Err(1));
    }
}
