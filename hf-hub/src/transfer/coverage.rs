use crate::error::{HFError, HFResult};

/// Coverage in one checkpoint chunk. Only its contiguous prefix is durable;
/// disjoint fragments stay in memory until their preceding gaps arrive.
pub(super) struct Coverage {
    spans: Vec<(u64, u64)>,
    prefix: u64,
}
impl Coverage {
    pub(super) fn new(prefix: u64) -> Self {
        Self {
            spans: vec![(0, prefix)],
            prefix,
        }
    }
    pub(super) fn prefix(&self) -> u64 {
        self.prefix
    }
    pub(super) fn insert(&mut self, start: u64, end: u64) -> HFResult<u64> {
        let mut spans = self.spans.clone();
        spans.push((start, end));
        spans.sort_unstable();
        let mut merged: Vec<(u64, u64)> = Vec::with_capacity(spans.len());
        for (start, end) in spans {
            if let Some(last) = merged.last_mut()
                && start <= last.1
            {
                last.1 = last.1.max(end);
            } else {
                merged.push((start, end));
            }
        }
        if merged.len() > 256 {
            return Err(HFError::malformed_response("too many disjoint download fragments"));
        }
        let prefix = merged.first().filter(|span| span.0 == 0).map_or(0, |span| span.1);
        let increment = prefix - self.prefix;
        self.prefix = prefix;
        self.spans = merged;
        Ok(increment)
    }
}

#[cfg(test)]
mod tests {
    use super::Coverage;
    #[test]
    fn disjoint_and_duplicate_fragments_do_not_inflate_saved_progress() {
        let mut coverage = Coverage::new(2);
        assert_eq!(coverage.insert(6, 8).unwrap(), 0);
        assert_eq!(coverage.prefix(), 2);
        assert_eq!(coverage.insert(4, 6).unwrap(), 0);
        assert_eq!(coverage.insert(0, 4).unwrap(), 6);
        assert_eq!(coverage.prefix(), 8);
        assert_eq!(coverage.insert(1, 7).unwrap(), 0);
    }
}
