pub const NUM_DATABASES: u8 = 16;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Phase {
    Fresh,
    Active,
}

/// Proof that the current command is the first of the session.
/// Only `Session::begin_command` can create one (private field).
#[derive(Debug)]
pub struct SelectPermit(());

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SelectError {
    /// SELECT was not the first command of the session.
    NotAtStart,
    /// Argument is not a base-10 integer (after UTF-8 decoding).
    NotAnInteger,
    /// Integer outside 0..NUM_DATABASES.
    OutOfRange,
}

impl SelectError {
    /// RESP error text, without the leading '-' or trailing CRLF.
    pub fn message(&self) -> &'static str {
        match self {
            SelectError::NotAtStart => {
                "ERR SELECT is only allowed as the first command of a session"
            }
            SelectError::NotAnInteger => "ERR value is not an integer or out of range",
            SelectError::OutOfRange => "ERR DB index is out of range",
        }
    }
}

#[derive(Debug)]
pub struct Session {
    phase: Phase,
    db: u8,
}

impl Session {
    pub fn new() -> Self {
        Session {
            phase: Phase::Fresh,
            db: 0,
        }
    }

    pub fn db(&self) -> u8 {
        self.db
    }

    /// MUST be called exactly once at the top of dispatch for EVERY command,
    /// before inspecting the command name or arity. Returns a permit only for
    /// the first command. Always leaves the session Active.
    pub fn begin_command(&mut self) -> Option<SelectPermit> {
        let first = self.phase == Phase::Fresh;
        self.phase = Phase::Active;
        first.then_some(SelectPermit(()))
    }

    /// Consumes the permit returned by `begin_command` for this same command.
    /// `None` -> Err(NotAtStart). Otherwise parse `index` (raw bytes ->
    /// UTF-8 -> i64); non-integer -> NotAnInteger; outside 0..16 -> OutOfRange;
    /// else set db. On any error db is unchanged (stays 0).
    pub fn select(
        &mut self,
        permit: Option<SelectPermit>,
        index: &[u8],
    ) -> Result<(), SelectError> {
        permit.ok_or(SelectError::NotAtStart)?;
        let n: i64 = std::str::from_utf8(index)
            .ok()
            .and_then(|s| s.parse().ok())
            .ok_or(SelectError::NotAnInteger)?;
        if !(0..i64::from(NUM_DATABASES)).contains(&n) {
            return Err(SelectError::OutOfRange);
        }
        self.db = n as u8;
        Ok(())
    }
}

impl Default for Session {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn new_session_is_db_zero() {
        assert_eq!(Session::new().db(), 0);
    }

    #[test]
    fn begin_command_permits_only_first() {
        let mut s = Session::new();
        assert!(s.begin_command().is_some());
        assert!(s.begin_command().is_none());
        assert!(s.begin_command().is_none());
    }

    #[test]
    fn first_select_sets_db() {
        let mut s = Session::new();
        let p = s.begin_command();
        assert_eq!(s.select(p, b"5"), Ok(()));
        assert_eq!(s.db(), 5);
    }

    #[test]
    fn select_bounds_ok() {
        for v in [&b"0"[..], &b"15"[..]] {
            let mut s = Session::new();
            let p = s.begin_command();
            assert_eq!(s.select(p, v), Ok(()));
        }
    }

    #[test]
    fn select_after_other_command_rejected() {
        let mut s = Session::new();
        let _ = s.begin_command();
        let p = s.begin_command();
        assert_eq!(s.select(p, b"3"), Err(SelectError::NotAtStart));
        assert_eq!(s.db(), 0);
    }

    #[test]
    fn second_select_rejected() {
        let mut s = Session::new();
        let p = s.begin_command();
        assert_eq!(s.select(p, b"4"), Ok(()));
        let p = s.begin_command();
        assert_eq!(s.select(p, b"7"), Err(SelectError::NotAtStart));
        assert_eq!(s.db(), 4);
    }

    #[test]
    fn failed_first_select_closes_window() {
        let mut s = Session::new();
        let p = s.begin_command();
        assert_eq!(s.select(p, b"16"), Err(SelectError::OutOfRange));
        let p = s.begin_command();
        assert_eq!(s.select(p, b"1"), Err(SelectError::NotAtStart));
        assert_eq!(s.db(), 0);
    }

    #[test]
    fn invalid_arguments() {
        let cases: [(&[u8], SelectError); 5] = [
            (b"-1", SelectError::OutOfRange),
            (b"abc", SelectError::NotAnInteger),
            (b"", SelectError::NotAnInteger),
            (b"99999999999999999999", SelectError::NotAnInteger),
            (b"\xff", SelectError::NotAnInteger),
        ];
        for (arg, expected) in cases {
            let mut s = Session::new();
            let p = s.begin_command();
            assert_eq!(s.select(p, arg), Err(expected));
            assert_eq!(s.db(), 0);
        }
    }
}
