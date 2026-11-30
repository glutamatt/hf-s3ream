//! hf-s3ream as a library: the pieces of the `hf-s3ream` binary, for other
//! tools that copy into Hugging Face Buckets.
//!
//! The binary (`src/main.rs`) is one user of this library. The pieces meant
//! for other tools are the copier's:
//! - [`cas_uploader`]: the Xet upload pipeline for buckets;
//! - [`bucket_client`]: the bucket batch API, with its `failed[]` list;
//! - [`brake`]: the adaptive rate toward CAS, and the latency of each upload call;
//! - [`memory`]: the part pool, sized from the cgroup memory limit;
//! - [`verify`]: the destination check after a copy;
//! - [`dest`]: the destination of a copy.
//!
//! The other modules (the S3 copy, the planner on HF Jobs, the fleet size)
//! are the binary's own. They are public because the binary is a separate
//! crate, not because their API is meant to stay stable.

pub mod brake;
pub mod bucket_client;
pub mod cas_uploader;
pub mod dest;
pub mod fleet;
pub mod growth;
pub mod jobs_client;
pub mod memory;
pub mod progress;
pub mod reco;
pub mod stop;
pub mod sync;
pub mod verify;

pub use dest::{parse_dest, BucketRef};
