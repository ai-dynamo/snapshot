// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES.
// SPDX-License-Identifier: Apache-2.0

use cuinterpose_protocol::{AllocationId, Manifest, Operation, Record};
use std::collections::BTreeSet;

pub(super) fn steps(manifest: &Manifest, serial: bool) -> Vec<Operation> {
    let groups = manifest
        .values()
        .flatten()
        .filter_map(|record| match record {
            Record::Multicast { allocation, .. } => Some(allocation.id),
            _ => None,
        })
        .collect();
    schedule(groups, serial)
}

fn schedule(groups: BTreeSet<AllocationId>, serial: bool) -> Vec<Operation> {
    use Operation::*;
    if !serial || groups.len() < 2 {
        return vec![RestoreMulticastDevices, RestoreMulticastBindings];
    }
    let mut steps = Vec::with_capacity(2 * groups.len() + 1);
    for id in groups {
        steps.push(AddMulticastGroup(id));
        steps.push(BindMulticastGroup(id));
    }
    steps.push(FinishMulticastGroups);
    steps
}

#[cfg(test)]
mod tests {
    use super::*;
    use Operation::*;

    #[test]
    fn stock_and_single_group_use_legacy_operations() {
        let stock = vec![RestoreMulticastDevices, RestoreMulticastBindings];
        assert_eq!(schedule(BTreeSet::new(), true), stock);
        assert_eq!(schedule(BTreeSet::from([[2; 16]]), true), stock);
        assert_eq!(schedule(BTreeSet::from([[2; 16], [1; 16]]), false), stock);
    }

    #[test]
    fn serialization_blocks_the_next_add_until_the_bind_barrier() {
        let (a, b) = ([1; 16], [2; 16]);
        assert_eq!(
            schedule(BTreeSet::from([b, a]), true),
            [
                AddMulticastGroup(a),
                BindMulticastGroup(a),
                AddMulticastGroup(b),
                BindMulticastGroup(b),
                FinishMulticastGroups,
            ]
        );
    }
}
