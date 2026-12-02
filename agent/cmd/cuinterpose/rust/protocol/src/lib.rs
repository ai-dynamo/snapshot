// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES.
// SPDX-License-Identifier: Apache-2.0

//! Inspection metadata travels in versioned MessagePack messages whose values own their
//! data. CUDA handles and process pointers never enter the format.

mod identity;
mod record;
mod transport;

#[doc(inline)]
pub use identity::{
    AllocationId, AllocationReference, FABRIC_HANDLE_BYTES, FabricHandle, NamespacePid,
};
#[doc(inline)]
pub use record::{
    BindingSource, BindingVersion, FabricKind, MemberRange, MemoryAccess, MemoryLocation,
    MulticastProperties, Record,
};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use std::{
    collections::BTreeMap,
    io,
    path::{Path, PathBuf},
    time::Duration,
};
#[doc(inline)]
pub use transport::{
    SESSION_MAX_MESSAGE_BYTES, connect, receive, receive_session, send, send_session,
};

pub const VERSION: u8 = 2;
// Limit allocations requested by socket frame prefixes and checkpoint files. Protocol
// messages contain metadata, never allocation contents.
pub const MAX_MESSAGE_BYTES: usize = 32 * 1024 * 1024;
pub const VIRTUAL_SHAREABLE_HANDLE_MAGIC: [u8; 4] = [b'C', b'U', b'I', VERSION];
pub const VIRTUAL_SHAREABLE_HANDLE_BYTES: usize =
    VIRTUAL_SHAREABLE_HANDLE_MAGIC.len() + size_of::<NamespacePid>() + size_of::<AllocationId>();

pub type Manifest = BTreeMap<NamespacePid, Vec<Record>>;

pub fn socket_path(socket_dir: &Path, namespace_pid: NamespacePid) -> PathBuf {
    socket_dir.join(format!("cuinterpose-{namespace_pid}.sock"))
}

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error(transparent)]
    Io(#[from] io::Error),
    #[error(transparent)]
    Encode(#[from] rmp_serde::encode::Error),
    #[error(transparent)]
    Decode(#[from] rmp_serde::decode::Error),
    #[error("{0}")]
    Invalid(&'static str),
    #[error("peer rejected export: {0}")]
    Remote(String),
}
pub type Result<T> = std::result::Result<T, Error>;

/// Encode `magic | creator namespace PID | allocation ID`.
pub fn encode_virtual_shareable_handle(
    reference: AllocationReference,
) -> Result<[u8; VIRTUAL_SHAREABLE_HANDLE_BYTES]> {
    if reference.id == [0; size_of::<AllocationId>()] {
        return Err(Error::Invalid("invalid allocation reference"));
    }
    let mut bytes = [0; VIRTUAL_SHAREABLE_HANDLE_BYTES];
    let (magic, fields) = bytes.split_at_mut(VIRTUAL_SHAREABLE_HANDLE_MAGIC.len());
    let (creator_pid, id) = fields.split_at_mut(size_of::<NamespacePid>());
    magic.copy_from_slice(&VIRTUAL_SHAREABLE_HANDLE_MAGIC);
    if reference.creator_pid == 0 {
        return Err(Error::Invalid("invalid creator namespace PID"));
    }
    creator_pid.copy_from_slice(&reference.creator_pid.to_le_bytes());
    id.copy_from_slice(&reference.id);
    Ok(bytes)
}

/// Decode `magic | creator namespace PID | allocation ID`.
pub fn decode_virtual_shareable_handle(
    bytes: &[u8; VIRTUAL_SHAREABLE_HANDLE_BYTES],
) -> Result<AllocationReference> {
    let (magic, fields) = bytes.split_at(VIRTUAL_SHAREABLE_HANDLE_MAGIC.len());
    if magic != VIRTUAL_SHAREABLE_HANDLE_MAGIC {
        return Err(Error::Invalid("invalid virtual shareable handle magic"));
    }
    let (creator_pid_bytes, id_bytes) = fields.split_at(size_of::<NamespacePid>());
    let mut creator_pid = [0; size_of::<NamespacePid>()];
    let mut id = [0; size_of::<AllocationId>()];
    creator_pid.copy_from_slice(creator_pid_bytes);
    id.copy_from_slice(id_bytes);
    let creator_pid = NamespacePid::from_le_bytes(creator_pid);
    if creator_pid == 0 {
        return Err(Error::Invalid("invalid creator namespace PID"));
    }
    if id == [0; size_of::<AllocationId>()] {
        return Err(Error::Invalid("invalid allocation reference"));
    }
    Ok(AllocationReference { id, creator_pid })
}

/// One lifecycle step on one process, with the arguments that step needs.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Operation {
    PrepareMulticast,
    /// Save each host-carrier allocation that the process owns. `owners` names the owner
    /// of every host-carrier allocation that the process holds.
    SaveAllocations {
        owners: Vec<AllocationOwner>,
    },
    PrepareUnicast,
    LoadAllocations,
    /// Import the allocations that another process owns. FABRIC holders import the
    /// handle that replaced the one they recorded.
    RestoreUnicast {
        replacements: Vec<FabricReplacement>,
    },
    RestoreMulticastCreators,
    RestoreMulticastImporters {
        replacements: Vec<FabricReplacement>,
    },
    RestoreMulticastDevices,
    RestoreMulticastBindings,
}

impl std::fmt::Display for Operation {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(match self {
            Self::PrepareMulticast => "PrepareMulticast",
            Self::SaveAllocations { .. } => "SaveAllocations",
            Self::PrepareUnicast => "PrepareUnicast",
            Self::LoadAllocations => "LoadAllocations",
            Self::RestoreUnicast { .. } => "RestoreUnicast",
            Self::RestoreMulticastCreators => "RestoreMulticastCreators",
            Self::RestoreMulticastImporters { .. } => "RestoreMulticastImporters",
            Self::RestoreMulticastDevices => "RestoreMulticastDevices",
            Self::RestoreMulticastBindings => "RestoreMulticastBindings",
        })
    }
}

/// Which existing holder saves and recreates one shared backing allocation.
/// This does not change the immutable allocation identity or retain its lifetime.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct AllocationOwner {
    pub allocation: AllocationReference,
    pub owner_pid: NamespacePid,
}

/// The kind of a FABRIC import that its process has not learned, as its creator recorded
/// it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ImportKind {
    pub allocation: AllocationReference,
    pub kind: FabricKind,
}

/// A fabric handle that a restored creator exported in place of the one it exported
/// before the checkpoint.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct FabricReplacement {
    pub old: FabricHandle,
    pub new: FabricHandle,
}

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Request {
    /// Enter checkpoint mode and return stable records. The application must already be
    /// paused because this request does not synchronize GPU work. The process first takes
    /// the kind of each FABRIC import that `imports` names, and refuses if it still holds
    /// an import of unknown kind.
    BeginCheckpoint {
        namespace_pid: NamespacePid,
        imports: Vec<ImportKind>,
    },
    Inspect {
        namespace_pid: NamespacePid,
    },
    Execute {
        namespace_pid: NamespacePid,
        operation: Operation,
    },
    Export {
        namespace_pid: NamespacePid,
        allocation: AllocationReference,
    },
}

#[derive(Debug, Serialize, Deserialize)]
pub struct Response {
    pub namespace_pid: NamespacePid,
    pub result: std::result::Result<Reply, String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Reply {
    Inspection {
        records: Vec<Record>,
    },
    /// SaveAllocations copied `bytes` into the host carrier.
    Saved {
        bytes: u64,
    },
    /// LoadAllocations copied `bytes` back from the host carrier, and the process exported
    /// `replacements` for the FABRIC allocations that it recreated.
    Loaded {
        bytes: u64,
        replacements: Vec<FabricReplacement>,
    },
    /// RestoreMulticastCreators exported `replacements` for the FABRIC multicast objects
    /// that the process recreated.
    MulticastRecreated {
        replacements: Vec<FabricReplacement>,
    },
    /// Any other operation completed.
    Completed,
    UnicastExport {
        size: u64,
        location: MemoryLocation,
    },
    MulticastExport {
        properties: MulticastProperties,
    },
}

#[derive(Serialize, Deserialize)]
struct Envelope<T> {
    version: u8,
    body: T,
}

/// Encode an owned metadata value with the current protocol version.
///
/// # Errors
/// Return serialization errors or an error if the encoded size exceeds
/// `MAX_MESSAGE_BYTES`.
pub fn encode<T: Serialize>(body: &T) -> Result<Vec<u8>> {
    let bytes = rmp_serde::to_vec_named(&Envelope {
        version: VERSION,
        body,
    })?;
    if bytes.len() > MAX_MESSAGE_BYTES {
        return Err(Error::Invalid("message exceeds size limit"));
    }
    Ok(bytes)
}

/// Decode one versioned metadata value without borrowing the input.
///
/// # Errors
/// Reject malformed, oversized, deeply nested, other-version, or trailing data.
pub fn decode<T: DeserializeOwned>(bytes: &[u8]) -> Result<T> {
    if bytes.len() > MAX_MESSAGE_BYTES {
        return Err(Error::Invalid("message exceeds size limit"));
    }
    let mut decoder = rmp_serde::Deserializer::new(io::Cursor::new(bytes));
    decoder.set_max_depth(32);
    let envelope = Envelope::<T>::deserialize(&mut decoder)?;
    if envelope.version != VERSION || decoder.position() != bytes.len() as u64 {
        return Err(Error::Invalid(
            "unsupported version or trailing message data",
        ));
    }
    Ok(envelope.body)
}

pub fn control_timeout() -> Duration {
    timeout("SNAPSHOT_CONTROL_TIMEOUT_SECONDS", 10)
}

pub fn operation_timeout(operation: &Operation) -> Duration {
    match operation {
        Operation::SaveAllocations { .. } | Operation::LoadAllocations => {
            timeout("SNAPSHOT_CARRIER_TIMEOUT_SECONDS", 3600)
        }
        _ => control_timeout(),
    }
}

fn timeout(variable: &str, fallback: u32) -> Duration {
    let seconds = std::env::var(variable)
        .ok()
        .and_then(|s| s.parse::<u32>().ok())
        .filter(|n| *n > 0 && *n <= i32::MAX as u32)
        .unwrap_or(fallback);
    Duration::from_secs(seconds.into())
}
