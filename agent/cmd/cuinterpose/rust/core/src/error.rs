// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES.
// SPDX-License-Identifier: Apache-2.0

//! Preserve internal error causes until returning through CUDA or control APIs.

use crate::memory::checkpoint::Phase;
use cudarc::driver::sys::{CUmemLocation, CUmemLocationType, CUresult};
use std::io;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("CUDA error {0:?}")]
    Cuda(CUresult),
    #[error("cuMemCreate on host NUMA node {node}: CUDA error {code:?}")]
    HostNumaAllocation { node: i32, code: CUresult },
    #[error("{operation}: {source}")]
    Io {
        operation: &'static str,
        #[source]
        source: io::Error,
    },
    #[error("peer export: {0}")]
    PeerExport(#[source] cuinterpose_protocol::Error),
    #[error("reply: {0}")]
    Reply(#[source] cuinterpose_protocol::Error),
    #[error("lifecycle out of order: expected {expected:?}, actual {actual:?}")]
    OutOfOrder { expected: Phase, actual: Phase },
    #[error("{handles} foreign allocation handles and {mappings} foreign mappings are still held")]
    ForeignMemoryHeld { handles: usize, mappings: usize },
    #[error("runtime startup: {0}")]
    Startup(&'static str),
    #[error("cuinterpose runtime previously failed")]
    RuntimeFailed,
    #[error("no replacement for imported fabric handle {0:?}")]
    MissingFabricReplacement(cuinterpose_protocol::FabricHandle),
    #[error("the kind of imported fabric handle {0:?} is unknown")]
    UnknownFabricKind(cuinterpose_protocol::FabricHandle),
}

pub type Result<T> = std::result::Result<T, Error>;

impl Error {
    pub fn allocating_at(self, location: CUmemLocation) -> Self {
        match (self, location.type_) {
            (Self::Cuda(code), CUmemLocationType::CU_MEM_LOCATION_TYPE_HOST_NUMA) => {
                Self::HostNumaAllocation {
                    node: location.id,
                    code,
                }
            }
            (error, _) => error,
        }
    }

    pub fn io(operation: &'static str, source: impl Into<io::Error>) -> Self {
        Self::Io {
            operation,
            source: source.into(),
        }
    }
}

impl From<CUresult> for Error {
    fn from(code: CUresult) -> Self {
        Self::Cuda(code)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use CUmemLocationType::{CU_MEM_LOCATION_TYPE_DEVICE, CU_MEM_LOCATION_TYPE_HOST_NUMA};
    use CUresult::CUDA_ERROR_INVALID_VALUE;

    #[test]
    fn allocation_error_identifies_the_requested_host_node() {
        let failure = |type_| {
            Error::Cuda(CUDA_ERROR_INVALID_VALUE).allocating_at(CUmemLocation { type_, id: 1 })
        };
        assert_eq!(
            failure(CU_MEM_LOCATION_TYPE_HOST_NUMA).to_string(),
            "cuMemCreate on host NUMA node 1: CUDA error CUDA_ERROR_INVALID_VALUE"
        );
        assert!(matches!(
            failure(CU_MEM_LOCATION_TYPE_DEVICE),
            Error::Cuda(CUDA_ERROR_INVALID_VALUE)
        ));
    }
}
