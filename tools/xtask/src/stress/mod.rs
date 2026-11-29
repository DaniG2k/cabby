//! `cargo xtask stress`: stress and worst-case scenarios, run only inside a Linux
//! container with hard limits (`docs/stress-testing.md`).

pub mod limits;
pub mod report;
