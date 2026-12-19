use chronicle_core::splitmix64;
use uuid::Uuid;

/// Deterministic PRNG seeded from `WorkflowExecutionStarted.seed`.
#[derive(Debug, Clone)]
pub struct DeterministicPrng {
    state: u64,
}

impl DeterministicPrng {
    pub fn new(seed: u64) -> Self {
        Self { state: seed }
    }

    pub fn next_u64(&mut self) -> u64 {
        let out = splitmix64(self.state);
        self.state = self.state.wrapping_add(0x9E37_79B9_7F4A_7C15);
        out
    }

    pub fn next_range(&mut self, max_exclusive: u64) -> u64 {
        if max_exclusive == 0 {
            return 0;
        }
        self.next_u64() % max_exclusive
    }

    pub fn next_uuid(&mut self) -> Uuid {
        let hi = self.next_u64();
        let lo = self.next_u64();
        let mut bytes = [0u8; 16];
        bytes[..8].copy_from_slice(&hi.to_be_bytes());
        bytes[8..].copy_from_slice(&lo.to_be_bytes());
        // RFC 4122 version 4 & variant bits for canonical UUID formatting.
        bytes[6] = (bytes[6] & 0x0f) | 0x40;
        bytes[8] = (bytes[8] & 0x3f) | 0x80;
        Uuid::from_bytes(bytes)
    }
}
