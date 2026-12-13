// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! GPU-free participant for the Go agent's grouped restore integration test.
//! The two processes hold opposite ends of a single exported allocation.
#[path = "../src/test_records.rs"]
mod test_records;

use cuinterpose_protocol::{
    self as protocol, FABRIC_HANDLE_BYTES, FabricHandle, FabricReplacement, Manifest, Operation,
    Reply, Request, Response,
};
use std::io::{Read, Write};
use std::os::unix::net::UnixListener;
use std::path::Path;

fn main() -> anyhow::Result<()> {
    let mut args = std::env::args().skip(1);
    let directory = args.next().expect("checkpoint directory");
    let role = args.next().expect("creator, importer or failing-importer");
    let importing = match role.as_str() {
        "creator" => false,
        "importer" | "failing-importer" => true,
        _ => anyhow::bail!("unknown participant role {role}"),
    };
    let pid = std::process::id();
    let records = |handle| {
        let [creator, importer] = test_records::fabric_sharing(pid, handle);
        if importing { importer } else { creator }
    };
    let replacement = FabricReplacement {
        old: FabricHandle([1; FABRIC_HANDLE_BYTES]),
        new: FabricHandle([2; FABRIC_HANDLE_BYTES]),
    };
    let mut handle = replacement.old;
    let manifest = Manifest::from([(pid, records(handle))]);
    std::fs::write(
        Path::new(&directory).join("cuinterpose.state"),
        protocol::encode(&manifest)?,
    )?;
    let listener = UnixListener::bind(protocol::socket_path(Path::new("/tmp"), pid))?;
    println!("ready");
    for connection in listener.incoming() {
        let socket = connection?;
        let (request, _) = protocol::receive::<Request>(&socket)?;
        let result = match request {
            Request::Inspect { namespace_pid } if namespace_pid == pid => Ok(Reply::Inspection {
                records: records(handle),
            }),
            Request::Execute {
                namespace_pid,
                operation,
            } if namespace_pid == pid => match operation {
                Operation::LoadAllocations => Ok(Reply::Loaded {
                    bytes: if importing { 0 } else { 4096 },
                    replacements: if importing { vec![] } else { vec![replacement] },
                }),
                Operation::RestoreUnicast { replacements } => {
                    if importing {
                        anyhow::ensure!(
                            replacements == [replacement],
                            "incorrect FABRIC replacement"
                        );
                        // Give the Go test a point at which neither workload can be released.
                        println!("import");
                        std::io::stdout().flush()?;
                        std::io::stdin().read_exact(&mut [0])?;
                    }
                    if role == "failing-importer" {
                        Err("scripted FABRIC import failed".to_string())
                    } else {
                        handle = replacement.new;
                        Ok(Reply::Completed)
                    }
                }
                Operation::RestoreMulticastCreators => Ok(Reply::MulticastRecreated {
                    replacements: vec![],
                }),
                Operation::RestoreMulticastImporters { .. }
                | Operation::RestoreMulticastDevices
                | Operation::RestoreMulticastBindings => Ok(Reply::Completed),
                other => anyhow::bail!("unexpected restore operation {other:?}"),
            },
            other => anyhow::bail!("unexpected participant request {other:?}"),
        };
        protocol::send(
            &socket,
            &Response {
                namespace_pid: pid,
                result,
            },
            None,
        )?;
    }
    Ok(())
}
