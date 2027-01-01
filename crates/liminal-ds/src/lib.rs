pub(crate) const COMMITTED_READ_CHUNK_SIZE: u64 = 8 * 1024 * 1024;

mod clock_check;

pub mod feather;
pub mod error;
pub mod json_codec;
pub mod layer;
pub mod metadata;
pub mod object_key;
pub mod store;
pub mod stream;
pub mod timestamp;
pub mod uri;
pub mod version;

pub use clock_check::ClockCheck;
pub use error::LiminalDsError;
pub use layer::{Layer, Location};
pub use metadata::{ContentType, FeatherCompression, JsonCompression, SystemMetadata};
pub use object_key::{ListEntry, PrefixEntry};
pub use store::{
    get_lineage, BatchDeleteSpec, DeleteOutcome, LineageNode, LiminalDS,
    PrefixLabelKey, StagedStream, StagedStreamState, StreamStatus, UncommittedStream,
};
pub use stream::{FollowEvent, StreamFollower, StreamReader, StreamWriter};
pub use timestamp::LdsTimestamp;
pub use version::LdsVersion;
pub use uri::LdsUri;
