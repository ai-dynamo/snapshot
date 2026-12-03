// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES.
// SPDX-License-Identifier: Apache-2.0

//! The Pods of a group validate as one topology. Each Pod names its processes by PID in
//! its own namespace, so the group names each process by its Pod's rank and that PID. A
//! FABRIC import does not name its creator, so it resolves to the process that exported
//! the same handle, in any Pod, and takes the creator's kind when its own process has not
//! learned it. A Pod alone is a group of one, which validates exactly as a single Pod
//! always has.

use crate::relay::Command;
use crate::topology::{self, AllocationSummary};
use anyhow::{Context, Result, bail, ensure};
use cuinterpose_protocol::{
    AllocationId, AllocationOwner, AllocationReference, FabricHandle, FabricKind,
    FabricReplacement, ImportKind, Manifest, MemoryLocation, MulticastProperties, NamespacePid,
    Record, Reply,
};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

pub type Rank = u32;

/// Every Pod's records by rank, each in the Pod's own PIDs and references.
pub type Pods = BTreeMap<Rank, Manifest>;

/// A process of the group: the rank of its Pod and its PID in that Pod's namespace.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct GroupPid {
    pub rank: Rank,
    pub pid: NamespacePid,
}

impl std::fmt::Display for GroupPid {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "rank {} pid {}", self.rank, self.pid)
    }
}

/// Linux PIDs stay below `PID_MAX_LIMIT`, so `REMOTE_OWNER` is never one.
const PID_MAX_LIMIT: NamespacePid = 1 << 22;

/// The owner that SaveAllocations names to a holder in another Pod. It is never a PID, and
/// holders only compare an owner with their own PID.
pub const REMOTE_OWNER: NamespacePid = NamespacePid::MAX;

/// The process that saves a host-carrier allocation, for one of its holders.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Owner {
    /// The holder's own reference to the allocation.
    pub allocation: AllocationReference,
    pub process: GroupPid,
}

impl Owner {
    /// The owner as SaveAllocations names it to `holder`: by PID in the holder's own Pod,
    /// and as `REMOTE_OWNER` in another Pod.
    pub fn named_to(self, holder: GroupPid) -> AllocationOwner {
        AllocationOwner {
            allocation: self.allocation,
            owner_pid: if self.process.rank == holder.rank {
                self.process.pid
            } else {
                REMOTE_OWNER
            },
        }
    }
}

/// Whether the coordinator runs for a Pod alone or for a Pod in a group.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Membership {
    #[default]
    Alone,
    /// Messages name each process's rank, even when only one Pod of the group has
    /// processes that use cuInterpose.
    Group,
}

/// How messages name a process: by its PID alone in a Pod alone, as they always have, and
/// with its rank in a group.
fn name(membership: Membership, process: GroupPid) -> String {
    match membership {
        Membership::Alone => process.pid.to_string(),
        Membership::Group => process.to_string(),
    }
}

/// A Pod alone, as a group of one.
#[cfg(test)]
pub fn alone(manifest: Manifest) -> Pods {
    Pods::from([(0, manifest)])
}

/// An allocation or multicast object: the reference by which its creator names it, and
/// that creator.
type Created = (AllocationReference, GroupPid);

/// A process's own reference to each allocation it holds, by the allocation's ID in the
/// group.
type OwnReferences = BTreeMap<AllocationId, AllocationReference>;

/// The other ranks whose processes share GPU memory with the processes of one rank
/// through FABRIC handles, in either direction. Two ranks share a multicast object when
/// a process of one imports a multicast object that a process of the other created.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct FabricPeers {
    /// Every rank that shares FABRIC memory or a multicast object with this one.
    pub peers: BTreeSet<Rank>,
    /// The peers that share a multicast object with this rank.
    pub multicast: BTreeSet<Rank>,
}

impl FabricPeers {
    /// Add `peer`, which shares an object of `kind` with this rank.
    fn share(&mut self, peer: Rank, kind: FabricKind) {
        self.peers.insert(peer);
        if kind == FabricKind::Multicast {
            self.multicast.insert(peer);
        }
    }

    /// What this rank shares and `published` does not: the peers that it gained, and
    /// the peers with which it gained a multicast object.
    pub fn gained(&self, published: &Self) -> Self {
        let gained = |now: &BTreeSet<Rank>, before| now.difference(before).copied().collect();
        Self {
            peers: gained(&self.peers, &published.peers),
            multicast: gained(&self.multicast, &published.multicast),
        }
    }
}

/// A group's records, validated as one topology.
pub struct Topology {
    allocations: Vec<AllocationSummary<GroupPid>>,
    /// For each process, its own reference to each allocation it holds.
    references: BTreeMap<GroupPid, OwnReferences>,
    /// For each process, the creator's kind of each FABRIC import whose kind the process
    /// has not learned.
    imports: BTreeMap<GroupPid, Vec<ImportKind>>,
    /// The bytes that each process copies to and from its host carrier: the size of every
    /// host-carrier allocation that it owns.
    carrier_bytes: BTreeMap<GroupPid, u64>,
    /// The FABRIC peers of each rank that has any.
    fabric_peers: BTreeMap<Rank, FabricPeers>,
    /// Whether messages name each process's rank.
    membership: Membership,
}

impl Topology {
    /// Resolve every Pod's records into the group and validate them as one topology.
    /// FABRIC importers take the creator's allocation size, location, and multicast
    /// properties, which they cannot observe themselves, and the creator's kind where they
    /// have not learned it. An import of unknown kind has no other records, so only
    /// BeginCheckpoint, which classifies it, adds it to the topology.
    pub fn validate(pods: &Pods, membership: Membership) -> Result<Self> {
        let mut creators = Creators::collect(pods, membership)?;
        let mut group = BTreeMap::new();
        let mut references = BTreeMap::new();
        let mut imports = BTreeMap::new();
        for (&rank, pod) in pods {
            for (&pid, records) in pod {
                ensure!(
                    pid != 0 && pid < PID_MAX_LIMIT,
                    "rank {rank}: namespace PID {pid} is not a Linux PID"
                );
                let process = GroupPid { rank, pid };
                let (resolved, held, unknown) = creators.resolve(process, records)?;
                group.insert(process, resolved);
                references.insert(process, held);
                imports.insert(process, unknown);
            }
        }
        // Resolution found the holder, the creator and the kind of every FABRIC import.
        let mut fabric_peers: BTreeMap<Rank, FabricPeers> = BTreeMap::new();
        for ((holder, _), ((_, creator), kind)) in &creators.imported {
            for (rank, peer) in [(holder.rank, creator.rank), (creator.rank, holder.rank)] {
                if rank != peer {
                    fabric_peers.entry(rank).or_default().share(peer, *kind);
                }
            }
        }
        let allocations = topology::validate(
            &group,
            |holder, allocation| creators.created(holder, allocation),
            |process| name(membership, process),
        )?;
        let mut carrier_bytes: BTreeMap<_, u64> =
            group.keys().map(|process| (*process, 0)).collect();
        for allocation in allocations.iter().filter(|a| a.uses_host_carrier()) {
            let bytes = carrier_bytes.entry(allocation.owner).or_default();
            *bytes = bytes.checked_add(allocation.size).with_context(|| {
                format!(
                    "participant {}: carrier size overflow",
                    name(membership, allocation.owner)
                )
            })?;
        }
        Ok(Self {
            allocations,
            references,
            imports,
            carrier_bytes,
            fabric_peers,
            membership,
        })
    }

    /// The FABRIC peers of `rank`.
    pub fn fabric_peers(&self, rank: Rank) -> FabricPeers {
        self.fabric_peers.get(&rank).cloned().unwrap_or_default()
    }

    /// The creator's kind of each FABRIC import of unknown kind that `process` holds, for
    /// BeginCheckpoint.
    pub fn imports(&self, process: GroupPid) -> Vec<ImportKind> {
        self.imports.get(&process).cloned().unwrap_or_default()
    }

    /// The owner of each host-carrier allocation that `process` holds, by that process's
    /// own reference, for SaveAllocations.
    pub fn owners(&self, process: GroupPid) -> Vec<Owner> {
        self.allocations
            .iter()
            .filter(|a| a.uses_host_carrier() && a.holders.contains(&process))
            .map(|allocation| Owner {
                allocation: self.references[&process][&allocation.reference.id],
                process: allocation.owner,
            })
            .collect()
    }

    /// Check what `process` replied to the step of `command`, including the bytes that it
    /// copied to or from its host carrier, and return the FABRIC handles that it exported
    /// in place of checkpointed ones.
    pub fn completed(
        &self,
        process: GroupPid,
        command: &Command,
        reply: Reply,
    ) -> Result<Vec<FabricReplacement>> {
        let participant = name(self.membership, process);
        let copied = |bytes: u64| {
            let expected = self
                .carrier_bytes
                .get(&process)
                .with_context(|| format!("participant {participant} is not in the topology"))?;
            ensure!(
                bytes == *expected,
                "participant {participant}: {command} copied {bytes} carrier bytes, expected {expected}"
            );
            Ok(())
        };
        match (command, reply) {
            (Command::SaveAllocations { .. }, Reply::Saved { bytes }) => {
                copied(bytes)?;
                Ok(Vec::new())
            }
            (
                Command::LoadAllocations,
                Reply::Loaded {
                    bytes,
                    replacements,
                },
            ) => {
                copied(bytes)?;
                Ok(replacements)
            }
            (Command::RestoreMulticastCreators, Reply::MulticastRecreated { replacements }) => {
                Ok(replacements)
            }
            (
                Command::PrepareMulticast
                | Command::PrepareUnicast
                | Command::RestoreUnicast { .. }
                | Command::RestoreMulticastImporters { .. }
                | Command::RestoreMulticastDevices
                | Command::RestoreMulticastBindings,
                Reply::Completed,
            ) => Ok(Vec::new()),
            (_, reply) => {
                bail!("participant {participant}: unexpected reply to {command}: {reply:?}")
            }
        }
    }
}

/// What creators record and their importers cannot observe, and what each importer
/// names by its FABRIC imports.
#[derive(Default)]
struct Creators {
    /// Whether messages name each process's rank.
    membership: Membership,
    /// The creator of each exported FABRIC handle and its kind.
    exporters: BTreeMap<FabricHandle, (Created, FabricKind)>,
    allocations: BTreeMap<Created, (u64, MemoryLocation)>,
    multicasts: BTreeMap<Created, MulticastProperties>,
    /// What each FABRIC import names and its creator's kind, by the importer and its own
    /// reference.
    imported: BTreeMap<(GroupPid, AllocationReference), (Created, FabricKind)>,
}

impl Creators {
    fn collect(pods: &Pods, membership: Membership) -> Result<Self> {
        let mut creators = Self {
            membership,
            ..Self::default()
        };
        for (&rank, pod) in pods {
            for (&pid, records) in pod {
                let process = GroupPid { rank, pid };
                for record in records {
                    match record {
                        Record::FabricExport {
                            allocation,
                            handle,
                            kind,
                        } => {
                            ensure!(
                                allocation.creator_pid == pid,
                                "participant {}: fabric export of {allocation:?} by a process that did not create it",
                                name(membership, process)
                            );
                            let creator = (*allocation, process);
                            if let Some(known) =
                                creators.exporters.insert(*handle, (creator, *kind))
                                && known != (creator, *kind)
                            {
                                bail!("fabric handle {handle:?} is exported by two creators");
                            }
                        }
                        Record::Allocation {
                            allocation,
                            size,
                            location,
                            ..
                        } if allocation.creator_pid == pid => {
                            creators
                                .allocations
                                .insert((*allocation, process), (*size, *location));
                        }
                        Record::Multicast {
                            allocation,
                            properties,
                            ..
                        } if allocation.creator_pid == pid => {
                            creators
                                .multicasts
                                .insert((*allocation, process), *properties);
                        }
                        _ => {}
                    }
                }
            }
        }
        // Importers of unknown kind take the kind of an export, so it must be the kind of
        // what its creator recorded.
        for (handle, (creator, kind)) in &creators.exporters {
            let (recorded, record) = match kind {
                FabricKind::Memory => (creators.allocations.contains_key(creator), "Allocation"),
                FabricKind::Multicast => (creators.multicasts.contains_key(creator), "Multicast"),
            };
            let (allocation, process) = creator;
            ensure!(
                recorded,
                "participant {}: fabric export {handle:?} is {kind:?}, but the participant has no {record} record of {allocation:?}",
                name(membership, *process)
            );
        }
        Ok(creators)
    }

    /// Resolve the FABRIC imports of `process` to what their creators exported. Returns
    /// its records, where each import takes what its creator recorded, without the FABRIC
    /// records that joined them, the process's own reference to each allocation it holds,
    /// by the allocation's ID in the group, and the creator's kind of each import whose
    /// kind the process has not learned.
    fn resolve(
        &mut self,
        process: GroupPid,
        records: &[Record],
    ) -> Result<(Vec<Record>, OwnReferences, Vec<ImportKind>)> {
        let participant = name(self.membership, process);
        let mut imports = BTreeMap::new();
        let mut unknown = Vec::new();
        for record in records {
            if let Record::FabricImport {
                allocation,
                handle,
                kind,
            } = record
            {
                ensure!(
                    allocation.creator_pid == 0,
                    "participant {participant}: fabric import {allocation:?} names a creator"
                );
                // A creator that released its last handle and mapping no longer exports
                // the handle, though importers keep the memory. Its contents cannot be
                // saved through the creator, so inspection refuses the checkpoint.
                let (creator, creator_kind) = self.exporters.get(handle).with_context(|| {
                    format!(
                        "participant {participant}: fabric import {handle:?} has no exporter in the group: its creator is in no Pod of the group or released it"
                    )
                })?;
                match kind {
                    None => unknown.push(ImportKind {
                        allocation: *allocation,
                        kind: *creator_kind,
                    }),
                    Some(kind) => ensure!(
                        kind == creator_kind,
                        "participant {participant}: fabric import {handle:?} is {kind:?}, but its creator exported {creator_kind:?}"
                    ),
                }
                ensure!(
                    imports
                        .insert(*allocation, (*creator, *creator_kind))
                        .is_none(),
                    "participant {participant}: fabric import {allocation:?} is recorded twice"
                );
            }
        }
        let mut resolved = Vec::with_capacity(records.len());
        let mut held = BTreeMap::new();
        for record in records {
            if matches!(
                record,
                Record::FabricExport { .. } | Record::FabricImport { .. }
            ) {
                continue;
            }
            let mut record = record.clone();
            // An importer cannot observe what its creator recorded, so it takes that.
            match &mut record {
                Record::Allocation {
                    allocation,
                    size,
                    location,
                    ..
                } => {
                    let creator = imports.get(allocation).map(|(creator, _)| creator);
                    if let Some((creator_size, creator_location)) =
                        creator.and_then(|creator| self.allocations.get(creator))
                    {
                        *size = *creator_size;
                        *location = *creator_location;
                    }
                    let id = creator.map_or(allocation.id, |(reference, _)| reference.id);
                    held.insert(id, *allocation);
                }
                Record::Multicast {
                    allocation,
                    properties,
                    ..
                } => {
                    if let Some(creator) = imports
                        .get(allocation)
                        .and_then(|(creator, _)| self.multicasts.get(creator))
                    {
                        *properties = *creator;
                    }
                }
                _ => {}
            }
            resolved.push(record);
        }
        self.imported.extend(
            imports
                .into_iter()
                .map(|(allocation, creator)| ((process, allocation), creator)),
        );
        Ok((resolved, held, unknown))
    }

    /// What `holder` names by `allocation`. A FABRIC import names what its creator
    /// exported, and any other reference names a process in the holder's own Pod. A
    /// creator PID of 0 without a FABRIC import names no process, and validation reports
    /// its missing creator.
    fn created(&self, holder: GroupPid, allocation: &AllocationReference) -> Created {
        self.imported
            .get(&(holder, *allocation))
            .map(|(created, _)| *created)
            .unwrap_or((
                *allocation,
                GroupPid {
                    pid: allocation.creator_pid,
                    ..holder
                },
            ))
    }
}

/// Old FABRIC handles and the ones that their restored creators exported in place of
/// them. Importers look up the handle that they recorded.
#[derive(Debug, Default)]
pub struct HandleTable(BTreeMap<FabricHandle, FabricHandle>);

impl HandleTable {
    /// Add the replacements that one restore phase returned.
    pub fn record(
        &mut self,
        replacements: impl IntoIterator<Item = FabricReplacement>,
    ) -> Result<()> {
        for FabricReplacement { old, new } in replacements {
            if let Some(known) = self.0.insert(old, new)
                && known != new
            {
                bail!("fabric handle {old:?} was replaced by two handles");
            }
        }
        Ok(())
    }

    pub fn replacements(&self) -> Vec<FabricReplacement> {
        self.0
            .iter()
            .map(|(old, new)| FabricReplacement {
                old: *old,
                new: *new,
            })
            .collect()
    }

    fn translate(&self, record: &mut Record) {
        if let Record::FabricExport { handle, .. } | Record::FabricImport { handle, .. } = record
            && let Some(new) = self.0.get(handle)
        {
            *handle = *new;
        }
    }
}

/// Check that the restored processes are the checkpointed ones, and that each holds the
/// records it was checkpointed with, after replacing each recorded FABRIC handle with the
/// one that restore exported. The check ends the restore, so it takes both sets of
/// records, and translates and sorts them in place.
pub fn verify_restored(
    mut saved: Pods,
    restored: Pods,
    handles: &HandleTable,
    membership: Membership,
) -> Result<()> {
    // The loop below compares only what was restored, so a checkpointed process that is
    // missing there would pass unnoticed.
    for (&rank, pod) in &saved {
        for &pid in pod.keys() {
            ensure!(
                restored
                    .get(&rank)
                    .is_some_and(|pod| pod.contains_key(&pid)),
                "checkpointed participant {} is not in the restored records",
                name(membership, GroupPid { rank, pid })
            );
        }
    }
    for (rank, pod) in restored {
        for (pid, mut actual) in pod {
            let process = GroupPid { rank, pid };
            let participant = format!("participant {}", name(membership, process));
            let expected = saved
                .get_mut(&rank)
                .and_then(|saved| saved.get_mut(&pid))
                .with_context(|| format!("restored {participant} is not in the manifest"))?;
            expected
                .iter_mut()
                .for_each(|record| handles.translate(record));
            actual.sort();
            expected.sort();
            ensure!(
                actual.len() == expected.len(),
                "restored topology does not match the checkpoint for {participant}: expected {} records, actual {} records",
                expected.len(),
                actual.len()
            );
            if let Some((index, (actual, expected))) = actual
                .iter()
                .zip(expected.iter())
                .enumerate()
                .find(|(_, (actual, expected))| actual != expected)
            {
                bail!(
                    "restored topology does not match the checkpoint for {participant}: record {index}: expected {expected:?}, actual {actual:?}"
                );
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_records::*;
    use cudarc::driver::sys::CUmemAllocationHandleType;

    const FABRIC: u32 = CUmemAllocationHandleType::CU_MEM_HANDLE_TYPE_FABRIC.0;
    /// Allocation `X` and multicast object `T`, created by process 1 of rank 0.
    const X: AllocationReference = AllocationReference {
        id: [5; 16],
        creator_pid: 1,
    };
    const T: AllocationReference = AllocationReference {
        id: [6; 16],
        creator_pid: 1,
    };

    fn handle(byte: u8) -> FabricHandle {
        FabricHandle([byte; 64])
    }

    /// How an importer names a FABRIC import, with an ID of its own.
    fn import(byte: u8) -> AllocationReference {
        AllocationReference {
            id: [byte; 16],
            creator_pid: 0,
        }
    }

    /// Shared FABRIC allocation `X`, mapped and exported as handle 1.
    fn creator() -> Vec<Record> {
        vec![
            with!(
                shared(),
                Allocation.allocation = X,
                Allocation.handle_types = FABRIC
            ),
            with!(mapping(), Mapping.allocation = X),
            Record::FabricExport {
                allocation: X,
                handle: handle(1),
                kind: FabricKind::Memory,
            },
        ]
    }

    /// An importer of `handle`, which records only what it can observe.
    fn importer(handle: FabricHandle) -> Vec<Record> {
        let local = import(9);
        vec![
            with!(
                shared(),
                Allocation.allocation = local,
                Allocation.handle_types = FABRIC,
                Allocation.size = 0
            ),
            with!(mapping(), Mapping.allocation = local),
            Record::FabricImport {
                allocation: local,
                handle,
                kind: Some(FabricKind::Memory),
            },
        ]
    }

    fn pods(ranks: impl IntoIterator<Item = (Rank, Vec<(NamespacePid, Vec<Record>)>)>) -> Pods {
        ranks
            .into_iter()
            .map(|(rank, pod)| (rank, pod.into_iter().collect()))
            .collect()
    }

    /// The FABRIC peers of `rank`, and those of them that share a multicast object with it.
    fn peers(topology: &Topology, rank: Rank) -> (Vec<Rank>, Vec<Rank>) {
        let FabricPeers { peers, multicast } = topology.fabric_peers(rank);
        (peers.into_iter().collect(), multicast.into_iter().collect())
    }

    fn refusal(pods: &Pods, membership: Membership) -> String {
        format!(
            "{:#}",
            Topology::validate(pods, membership)
                .err()
                .expect("accepted")
        )
    }

    fn process(rank: Rank, pid: NamespacePid) -> GroupPid {
        GroupPid { rank, pid }
    }

    /// The carrier bytes that `pid` in `rank` copies, and the owners it is told.
    fn carrier(topology: &Topology, rank: Rank, pid: NamespacePid) -> (u64, Vec<Owner>) {
        let process = process(rank, pid);
        (topology.carrier_bytes[&process], topology.owners(process))
    }

    #[test]
    fn a_pod_alone_validates_and_names_owners_as_before() {
        let topology = Topology::validate(
            &alone(Manifest::from([
                (1, vec![shared(), mapping()]),
                (2, vec![shared()]),
            ])),
            Membership::Alone,
        )
        .unwrap();
        assert_eq!(
            carrier(&topology, 0, 1),
            (
                4096,
                vec![Owner {
                    allocation: A,
                    process: process(0, 1)
                }]
            )
        );
        let (bytes, owners) = carrier(&topology, 0, 2);
        let named = owners[0].named_to(process(0, 2));
        assert_eq!((bytes, named.owner_pid), (0, 1));
        // A Pod alone keeps the per-Pod messages.
        let invalid = alone(Manifest::from([(
            1,
            vec![allocation(), with!(mapping(), Mapping.size = 8192)],
        )]));
        assert!(
            refusal(&invalid, Membership::Alone).starts_with("participant 1: invalid mapping"),
            "{}",
            refusal(&invalid, Membership::Alone)
        );
    }

    #[test]
    fn a_group_names_ranks_even_when_one_pod_has_processes() {
        let invalid = |rank| {
            pods([(
                rank,
                vec![(1, vec![allocation(), with!(mapping(), Mapping.size = 8192)])],
            )])
        };
        for rank in [0, 1] {
            let error = refusal(&invalid(rank), Membership::Group);
            assert!(
                error.starts_with(&format!("participant rank {rank} pid 1: invalid mapping")),
                "{error}"
            );
        }
        let error = refusal(&invalid(0), Membership::Alone);
        assert!(
            error.starts_with("participant 1: invalid mapping"),
            "{error}"
        );
    }

    #[test]
    fn equal_pids_in_different_pods_stay_distinct() {
        let other = with!(allocation(), Allocation.allocation.id = [7; 16]);
        let topology = Topology::validate(
            &pods([
                (0, vec![(1, vec![allocation(), mapping()])]),
                (1, vec![(1, vec![other])]),
            ]),
            Membership::Group,
        )
        .unwrap();
        assert!(topology.owners(process(0, 1)).is_empty());
        // The same records twice name one allocation twice.
        let error = refusal(
            &pods([
                (0, vec![(1, vec![allocation()])]),
                (1, vec![(1, vec![allocation()])]),
            ]),
            Membership::Group,
        );
        assert!(
            error.starts_with("participant rank 1 pid 1: inconsistent allocation metadata"),
            "{error}"
        );
    }

    #[test]
    fn fabric_importer_in_another_pod_resolves_to_its_creator() {
        let topology = Topology::validate(
            &pods([
                (0, vec![(1, creator())]),
                (1, vec![(1, importer(handle(1)))]),
            ]),
            Membership::Group,
        )
        .unwrap();
        // The two ranks share FABRIC memory, in both directions, and no multicast object.
        assert_eq!(peers(&topology, 0), (vec![1], vec![]));
        assert_eq!(peers(&topology, 1), (vec![0], vec![]));
        // Only the creator saves, and it owns the importer's allocation too.
        assert_eq!(
            carrier(&topology, 0, 1),
            (
                4096,
                vec![Owner {
                    allocation: X,
                    process: process(0, 1)
                }]
            )
        );
        let owner = Owner {
            allocation: import(9),
            process: process(0, 1),
        };
        assert_eq!(carrier(&topology, 1, 1), (0, vec![owner]));
        // SaveAllocations names the owner by PID only to a holder in the owner's Pod.
        assert_eq!(
            owner.named_to(process(1, 1)),
            AllocationOwner {
                allocation: import(9),
                owner_pid: REMOTE_OWNER
            }
        );
        assert_eq!(owner.named_to(process(0, 2)).owner_pid, 1);
    }

    #[test]
    fn fabric_creator_owns_its_allocation_before_an_earlier_importer() {
        // The importer comes first by group PID. A creator holds every allocation that
        // it exported, so it still saves the backing, and the importer, which records no
        // size, never does.
        let topology = Topology::validate(
            &pods([
                (0, vec![(1, importer(handle(1)))]),
                (1, vec![(1, creator())]),
            ]),
            Membership::Group,
        )
        .unwrap();
        assert_eq!(
            carrier(&topology, 0, 1),
            (
                0,
                vec![Owner {
                    allocation: import(9),
                    process: process(1, 1)
                }]
            )
        );
        assert_eq!(carrier(&topology, 1, 1).0, 4096);
    }

    #[test]
    fn fabric_importer_in_the_same_pod_names_its_creator_as_owner() {
        let topology = Topology::validate(
            &alone(Manifest::from([(1, creator()), (2, importer(handle(1)))])),
            Membership::Alone,
        )
        .unwrap();
        // Sharing within a Pod makes no FABRIC peers.
        assert_eq!(topology.fabric_peers(0), FabricPeers::default());
        assert_eq!(
            topology.owners(process(0, 2)),
            [Owner {
                allocation: import(9),
                process: process(0, 1)
            }]
        );
    }

    #[test]
    fn fabric_records_that_do_not_join_are_refused() {
        let error = refusal(
            &pods([
                (0, vec![(1, creator())]),
                (1, vec![(1, importer(handle(2)))]),
            ]),
            Membership::Group,
        );
        assert!(error.contains("has no exporter in the group"), "{error}");
        // An importer alone cannot find its creator, as when the creator released it.
        let error = refusal(
            &pods([(1, vec![(1, importer(handle(1)))])]),
            Membership::Group,
        );
        assert!(error.contains("has no exporter in the group"), "{error}");
        // One reference cannot import two handles.
        let mut other = creator();
        other[2] = Record::FabricExport {
            allocation: X,
            handle: handle(2),
            kind: FabricKind::Memory,
        };
        let mut twice = importer(handle(1));
        twice.push(Record::FabricImport {
            allocation: import(9),
            handle: handle(2),
            kind: Some(FabricKind::Memory),
        });
        let error = refusal(
            &pods([
                (0, vec![(1, creator())]),
                (1, vec![(1, twice)]),
                (2, vec![(1, other)]),
            ]),
            Membership::Group,
        );
        assert!(error.contains("is recorded twice"), "{error}");
        let mut twice = creator();
        twice[0] = with!(twice[0].clone(), Allocation.allocation.id = [8; 16]);
        twice.push(Record::FabricExport {
            allocation: AllocationReference { id: [8; 16], ..X },
            handle: handle(1),
            kind: FabricKind::Memory,
        });
        let error = refusal(&alone(Manifest::from([(1, twice)])), Membership::Alone);
        assert!(error.contains("exported by two creators"), "{error}");
        let error = refusal(
            &alone(Manifest::from([
                (1, creator()),
                (
                    2,
                    vec![Record::FabricExport {
                        allocation: X,
                        handle: handle(1),
                        kind: FabricKind::Memory,
                    }],
                ),
            ])),
            Membership::Alone,
        );
        assert!(error.contains("did not create it"), "{error}");
        let mut named = importer(handle(1));
        named[2] = Record::FabricImport {
            allocation: X,
            handle: handle(1),
            kind: Some(FabricKind::Memory),
        };
        let error = refusal(
            &pods([(0, vec![(1, creator())]), (1, vec![(1, named)])]),
            Membership::Group,
        );
        assert!(error.contains("names a creator"), "{error}");
    }

    #[test]
    fn fabric_imports_of_unknown_kind_take_their_creators_kinds() {
        // The creator exports `X` as handle 1 and a one-device team `T` as handle 3.
        let mut creator = creator();
        creator.extend([
            with!(
                multicast(),
                Multicast.allocation = T,
                Multicast.properties.handle_types = u64::from(FABRIC)
            ),
            with!(device(), MulticastDevice.allocation = T),
            with!(
                binding(),
                MulticastBinding.allocation = T,
                MulticastBinding.source = member(X, 0)
            ),
            Record::FabricExport {
                allocation: T,
                handle: handle(3),
                kind: FabricKind::Multicast,
            },
        ]);
        // The importer made no call that only one kind accepts, so it records nothing else.
        let importer = [(9, 1), (4, 3)].map(|(id, byte)| Record::FabricImport {
            allocation: import(id),
            handle: handle(byte),
            kind: None,
        });
        let kinds = vec![
            ImportKind {
                allocation: import(9),
                kind: FabricKind::Memory,
            },
            ImportKind {
                allocation: import(4),
                kind: FabricKind::Multicast,
            },
        ];
        let topology = Topology::validate(
            &pods([
                (0, vec![(1, creator.clone())]),
                (1, vec![(1, importer.to_vec())]),
            ]),
            Membership::Group,
        )
        .unwrap();
        assert_eq!(topology.imports(process(1, 1)), kinds);
        assert!(topology.imports(process(0, 1)).is_empty());
        // An import of unknown kind shares what its creator made like any other, so the
        // import of `T` makes the two ranks share a multicast object.
        assert_eq!(peers(&topology, 1), (vec![0], vec![0]));
        assert_eq!(peers(&topology, 0), (vec![1], vec![1]));
        // Until BeginCheckpoint classifies the imports, the creator holds `X` alone.
        assert!(topology.owners(process(1, 1)).is_empty());
        let topology = Topology::validate(
            &alone(Manifest::from([(1, creator), (2, importer.to_vec())])),
            Membership::Alone,
        )
        .unwrap();
        assert_eq!(topology.imports(process(0, 2)), kinds);
    }

    #[test]
    fn ranks_that_share_a_multicast_object_are_multicast_peers() {
        // Rank 0 exports `X` as handle 1 and a one-device team `T` as handle 3.
        let mut creator = creator();
        creator.extend([
            with!(
                multicast(),
                Multicast.allocation = T,
                Multicast.properties.handle_types = u64::from(FABRIC)
            ),
            with!(device(), MulticastDevice.allocation = T),
            with!(
                binding(),
                MulticastBinding.allocation = T,
                MulticastBinding.source = member(X, 0)
            ),
            Record::FabricExport {
                allocation: T,
                handle: handle(3),
                kind: FabricKind::Multicast,
            },
        ]);
        // An importer of `T` that has only mapped it.
        let team = vec![Record::FabricImport {
            allocation: import(4),
            handle: handle(3),
            kind: None,
        }];
        // Ranks 1 and 2 both import `T`.
        let topology = Topology::validate(
            &pods([
                (0, vec![(1, creator.clone())]),
                (1, vec![(1, team.clone())]),
                (2, vec![(1, team.clone())]),
            ]),
            Membership::Group,
        )
        .unwrap();
        assert_eq!(peers(&topology, 0), (vec![1, 2], vec![1, 2]));
        assert_eq!(peers(&topology, 1), (vec![0], vec![0]));
        assert_eq!(peers(&topology, 2), (vec![0], vec![0]));
        // Rank 1 imports only `X`, and rank 2 only `T`.
        let topology = Topology::validate(
            &pods([
                (0, vec![(1, creator)]),
                (1, vec![(1, importer(handle(1)))]),
                (2, vec![(1, team)]),
            ]),
            Membership::Group,
        )
        .unwrap();
        assert_eq!(peers(&topology, 0), (vec![1, 2], vec![2]));
        assert_eq!(peers(&topology, 1), (vec![0], vec![]));
        assert_eq!(peers(&topology, 2), (vec![0], vec![0]));
        // A rank gains what it shares now and inspection did not publish.
        let shares = |peers: &[Rank], multicast: &[Rank]| FabricPeers {
            peers: peers.iter().copied().collect(),
            multicast: multicast.iter().copied().collect(),
        };
        let published = shares(&[1, 2], &[2]);
        assert_eq!(
            shares(&[1, 2, 3], &[1, 2]).gained(&published),
            shares(&[3], &[1])
        );
        // Losing a peer or a multicast object gains nothing.
        assert_eq!(shares(&[1], &[]).gained(&published), FabricPeers::default());
    }

    #[test]
    fn fabric_import_whose_kind_differs_from_its_creators_is_refused() {
        let mut named = importer(handle(1));
        named[2] = Record::FabricImport {
            allocation: import(9),
            handle: handle(1),
            kind: Some(FabricKind::Multicast),
        };
        let error = refusal(
            &pods([(0, vec![(1, creator())]), (1, vec![(1, named)])]),
            Membership::Group,
        );
        assert!(
            error.contains("is Multicast, but its creator exported Memory"),
            "{error}"
        );
    }

    #[test]
    fn fabric_export_of_another_kind_than_its_creator_recorded_is_refused() {
        // The creator records `X` as memory and `T` as a one-device team, and exports
        // one of them as the other kind, which an importer of unknown kind would take.
        let mut creator = creator();
        creator.extend([
            with!(
                multicast(),
                Multicast.allocation = T,
                Multicast.properties.handle_types = u64::from(FABRIC)
            ),
            with!(device(), MulticastDevice.allocation = T),
            with!(
                binding(),
                MulticastBinding.allocation = T,
                MulticastBinding.source = member(X, 0)
            ),
        ]);
        let importer = vec![Record::FabricImport {
            allocation: import(9),
            handle: handle(1),
            kind: None,
        }];
        for (allocation, kind, record) in [
            (X, FabricKind::Multicast, "Multicast"),
            (T, FabricKind::Memory, "Allocation"),
        ] {
            let mut exporter = creator.clone();
            exporter[2] = Record::FabricExport {
                allocation,
                handle: handle(1),
                kind,
            };
            let error = refusal(
                &pods([(0, vec![(1, exporter)]), (1, vec![(1, importer.clone())])]),
                Membership::Group,
            );
            assert!(
                error.contains(&format!(
                    "is {kind:?}, but the participant has no {record} record"
                )),
                "{error}"
            );
        }
    }

    #[test]
    fn posix_sharing_cannot_span_pods() {
        // Process 1 of rank 1 holds a POSIX import from its own Pod's process 1.
        let error = refusal(
            &pods([
                (0, vec![(1, vec![shared(), mapping()])]),
                (1, vec![(2, vec![shared(), mapping()])]),
            ]),
            Membership::Group,
        );
        assert!(error.contains("missing creator participant"), "{error}");
    }

    /// Multicast object `T` for two devices: rank 0 creates and exports it as handle 3,
    /// rank 1 imports it, and each Pod binds a member allocation of its own.
    fn team(member_rank: Rank) -> (Pods, Pods) {
        let properties = cuinterpose_protocol::MulticastProperties {
            devices: 2,
            size: 4096,
            handle_types: u64::from(FABRIC),
            flags: 0,
        };
        let holder = |object: AllocationReference, allocation: AllocationReference| {
            vec![
                with!(
                    shared(),
                    Allocation.allocation = allocation,
                    Allocation.handle_types = FABRIC
                ),
                with!(mapping(), Mapping.allocation = allocation),
                with!(device(), MulticastDevice.allocation = object),
                with!(
                    binding(),
                    MulticastBinding.allocation = object,
                    MulticastBinding.source = member(allocation, 0)
                ),
            ]
        };
        let mut creator = holder(T, X);
        creator.push(with!(
            multicast(),
            Multicast.allocation = T,
            Multicast.properties = properties
        ));
        creator.push(Record::FabricExport {
            allocation: T,
            handle: handle(3),
            kind: FabricKind::Multicast,
        });
        let local = import(4);
        let mut importer = holder(local, AllocationReference { id: [7; 16], ..X });
        importer.push(with!(
            multicast(),
            Multicast.allocation = local,
            Multicast.properties = cuinterpose_protocol::MulticastProperties {
                devices: 0,
                size: 0,
                handle_types: u64::from(FABRIC),
                flags: 0,
            }
        ));
        importer.push(Record::FabricImport {
            allocation: local,
            handle: handle(3),
            kind: Some(FabricKind::Multicast),
        });
        (
            pods([
                (0, vec![(1, creator.clone())]),
                (member_rank, vec![(1, importer.clone())]),
            ]),
            pods([(0, vec![(1, creator)])]),
        )
    }

    #[test]
    fn multicast_team_may_span_pods() {
        let (group, creator_alone) = team(1);
        let topology = Topology::validate(&group, Membership::Group).unwrap();
        assert_eq!(carrier(&topology, 0, 1).0, 4096);
        assert_eq!(carrier(&topology, 1, 1).0, 4096);
        // The two ranks share the team, which rank 1 imports with its kind.
        assert_eq!(peers(&topology, 0), (vec![1], vec![1]));
        assert_eq!(peers(&topology, 1), (vec![0], vec![0]));
        // The error names the creator's rank, since other Pods may reuse its PID.
        let error = refusal(&creator_alone, Membership::Group);
        assert!(
            error.starts_with("participant rank 0 pid 1: incomplete multicast device group"),
            "{error}"
        );
    }

    #[test]
    fn replies_must_match_their_step_and_the_carrier_bytes() {
        let topology = Topology::validate(
            &pods([
                (0, vec![(1, creator())]),
                (1, vec![(1, importer(handle(1)))]),
            ]),
            Membership::Group,
        )
        .unwrap();
        let save = Command::SaveAllocations {
            owners: BTreeMap::new(),
        };
        let saved =
            |rank, bytes| topology.completed(process(rank, 1), &save, Reply::Saved { bytes });
        saved(0, 4096).unwrap();
        saved(1, 0).unwrap();
        let error = format!("{:#}", saved(1, 4096).unwrap_err());
        assert_eq!(
            error,
            "participant rank 1 pid 1: SaveAllocations copied 4096 carrier bytes, expected 0"
        );
        // An owner returns the FABRIC handles that it exported when it loads.
        let replacement = FabricReplacement {
            old: handle(1),
            new: handle(2),
        };
        let loaded = Reply::Loaded {
            bytes: 4096,
            replacements: vec![replacement],
        };
        assert_eq!(
            topology
                .completed(process(0, 1), &Command::LoadAllocations, loaded)
                .unwrap(),
            [replacement]
        );
        let error = format!(
            "{:#}",
            topology
                .completed(
                    process(0, 1),
                    &Command::PrepareUnicast,
                    Reply::Saved { bytes: 0 }
                )
                .unwrap_err()
        );
        assert!(
            error.starts_with("participant rank 0 pid 1: unexpected reply to PrepareUnicast"),
            "{error}"
        );
    }

    #[test]
    fn pids_must_be_linux_pids() {
        for pid in [0, PID_MAX_LIMIT] {
            let error = refusal(&pods([(0, vec![(pid, vec![])])]), Membership::Group);
            assert_eq!(
                error,
                format!("rank 0: namespace PID {pid} is not a Linux PID")
            );
        }
    }

    #[test]
    fn ranks_past_1023_validate_and_plan() {
        for rank in [1024, Rank::MAX] {
            // A team spans rank 0 and `rank`, whose process 2 imports `X` too.
            let (mut group, _) = team(rank);
            let creator = group.get_mut(&0).and_then(|pod| pod.get_mut(&1)).unwrap();
            creator.push(Record::FabricExport {
                allocation: X,
                handle: handle(1),
                kind: FabricKind::Memory,
            });
            group.get_mut(&rank).unwrap().insert(2, importer(handle(1)));
            let topology = Topology::validate(&group, Membership::Group).unwrap();
            assert_eq!(carrier(&topology, 0, 1).0, 4096);
            assert_eq!(carrier(&topology, rank, 1).0, 4096);
            let owner = Owner {
                allocation: import(9),
                process: process(0, 1),
            };
            assert_eq!(carrier(&topology, rank, 2), (0, vec![owner]));
            assert_eq!(owner.named_to(process(rank, 2)).owner_pid, REMOTE_OWNER);
            let save = Command::SaveAllocations {
                owners: BTreeMap::new(),
            };
            let saved = |bytes| topology.completed(process(rank, 1), &save, Reply::Saved { bytes });
            saved(4096).unwrap();
            assert_eq!(
                format!("{:#}", saved(0).unwrap_err()),
                format!(
                    "participant rank {rank} pid 1: SaveAllocations copied 0 carrier bytes, expected 4096"
                )
            );
        }
    }

    #[test]
    fn handle_table_keeps_one_replacement_per_handle() {
        let mut table = HandleTable::default();
        let replacement = FabricReplacement {
            old: handle(1),
            new: handle(2),
        };
        table.record([replacement, replacement]).unwrap();
        assert_eq!(table.replacements(), [replacement]);
        let other = FabricReplacement {
            new: handle(3),
            ..replacement
        };
        let error = format!("{:#}", table.record([other]).unwrap_err());
        assert!(error.contains("replaced by two handles"), "{error}");
    }

    #[test]
    fn restored_records_match_after_handle_translation() {
        let saved = pods([
            (0, vec![(1, creator())]),
            (1, vec![(1, importer(handle(1)))]),
        ]);
        let mut restored = saved.clone();
        for pod in restored.values_mut() {
            for records in pod.values_mut() {
                for record in records {
                    if let Record::FabricExport { handle: h, .. }
                    | Record::FabricImport { handle: h, .. } = record
                    {
                        *h = handle(2);
                    }
                }
            }
        }
        let mut table = HandleTable::default();
        let error = format!(
            "{:#}",
            verify_restored(saved.clone(), restored.clone(), &table, Membership::Group)
                .unwrap_err()
        );
        assert!(
            error.starts_with(
                "restored topology does not match the checkpoint for participant rank 0 pid 1"
            ),
            "{error}"
        );
        table
            .record([FabricReplacement {
                old: handle(1),
                new: handle(2),
            }])
            .unwrap();
        verify_restored(saved.clone(), restored.clone(), &table, Membership::Group).unwrap();
        let mut extra = restored;
        extra.get_mut(&1).unwrap().insert(2, Vec::new());
        let error = format!(
            "{:#}",
            verify_restored(saved, extra, &table, Membership::Group).unwrap_err()
        );
        assert_eq!(
            error,
            "restored participant rank 1 pid 2 is not in the manifest"
        );
    }

    #[test]
    fn every_checkpointed_participant_must_be_restored() {
        let table = HandleTable::default();
        let refused = |saved: &Pods, restored: Pods, membership| {
            let result = verify_restored(saved.clone(), restored, &table, membership);
            format!("{:#}", result.expect_err("accepted"))
        };
        // Processes 1 and 2 of each of two ranks were checkpointed.
        let pod = || vec![(1, vec![allocation()]), (2, vec![])];
        let saved = pods([(0, pod()), (1, pod())]);
        // Process 2 of rank 1 is missing, and then the whole of rank 1.
        let mut restored = saved.clone();
        restored.get_mut(&1).unwrap().remove(&2);
        assert_eq!(
            refused(&saved, restored.clone(), Membership::Group),
            "checkpointed participant rank 1 pid 2 is not in the restored records"
        );
        restored.remove(&1);
        assert_eq!(
            refused(&saved, restored, Membership::Group),
            "checkpointed participant rank 1 pid 1 is not in the restored records"
        );
        // A Pod alone names the process without a rank.
        let saved = alone(Manifest::from_iter(pod()));
        let mut restored = saved.clone();
        restored.get_mut(&0).unwrap().remove(&2);
        assert_eq!(
            refused(&saved, restored, Membership::Alone),
            "checkpointed participant 2 is not in the restored records"
        );
        assert_eq!(
            refused(&saved, Pods::new(), Membership::Alone),
            "checkpointed participant 1 is not in the restored records"
        );
        verify_restored(saved.clone(), saved, &table, Membership::Alone).unwrap();
    }
}
