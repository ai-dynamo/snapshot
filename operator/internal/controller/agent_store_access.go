// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"fmt"
	"sort"
	"sync"

	rbacv1 "k8s.io/api/rbac/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	"sigs.k8s.io/controller-runtime/pkg/client"

	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
)

// AgentStoreAccess keeps the rules of the Role that lets the agent read the
// Secrets and ConfigMaps that stores name. The Role lists them by name, so the
// agent can read nothing else in the namespace. A rule whose list would be
// empty is left out, because an empty list allows every object.
//
// +kubebuilder:rbac:groups=rbac.authorization.k8s.io,resources=roles,verbs=get;update
type AgentStoreAccess struct {
	// Client lists the stores and updates the Role.
	Client client.Client
	// Reader reads the Role without a cache.
	Reader    client.Reader
	Namespace string
	// RoleName is the Role of the agent. Empty turns the maintenance off.
	RoleName string

	// mu makes a call of Ensure one step. The reconciles of four stores share
	// this value, and a call with an older list of stores must not write over a
	// newer one.
	mu sync.Mutex
}

// Ensure makes the rules of the Role match the stores that exist now. The
// operator calls it before it sets a store Ready, so the agent can read the
// Secret at the first binding.
func (a *AgentStoreAccess) Ensure(ctx context.Context) error {
	if a == nil || a.RoleName == "" {
		return nil
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	stores := &snapshotv1alpha1.SnapshotStoreList{}
	if err := a.Client.List(ctx, stores); err != nil {
		return fmt.Errorf("list SnapshotStores: %w", err)
	}
	role := &rbacv1.Role{}
	key := client.ObjectKey{Namespace: a.Namespace, Name: a.RoleName}
	if err := a.Reader.Get(ctx, key, role); err != nil {
		return fmt.Errorf("get Role %q: %w", a.RoleName, err)
	}
	desired := agentStoreRules(stores.Items)
	if equality.Semantic.DeepEqual(role.Rules, desired) {
		return nil
	}
	role.Rules = desired
	if err := a.Client.Update(ctx, role); err != nil {
		return fmt.Errorf("update Role %q: %w", a.RoleName, err)
	}
	return nil
}

// namesObjectForTheAgent reports whether the store names a Secret or a ConfigMap that the agent
// reads. Only such a store needs a rule in the Role.
func namesObjectForTheAgent(store *snapshotv1alpha1.SnapshotStore) bool {
	if store.Spec.S3 == nil {
		return false
	}
	secret, caBundle := store.Spec.S3.CredentialsSecretRef, store.Spec.S3.CABundleConfigMapRef
	return (secret != nil && secret.Name != "") || (caBundle != nil && caBundle.Name != "")
}

// agentStoreRules returns the rules that read the Secrets and ConfigMaps of
// the stores, each list sorted and without repeats.
func agentStoreRules(stores []snapshotv1alpha1.SnapshotStore) []rbacv1.PolicyRule {
	secrets := map[string]struct{}{}
	configMaps := map[string]struct{}{}
	for _, store := range stores {
		if store.Spec.S3 == nil {
			continue
		}
		if ref := store.Spec.S3.CredentialsSecretRef; ref != nil && ref.Name != "" {
			secrets[ref.Name] = struct{}{}
		}
		if ref := store.Spec.S3.CABundleConfigMapRef; ref != nil && ref.Name != "" {
			configMaps[ref.Name] = struct{}{}
		}
	}
	var rules []rbacv1.PolicyRule
	for _, resource := range []struct {
		name  string
		names map[string]struct{}
	}{{"secrets", secrets}, {"configmaps", configMaps}} {
		if len(resource.names) == 0 {
			continue
		}
		names := make([]string, 0, len(resource.names))
		for name := range resource.names {
			names = append(names, name)
		}
		sort.Strings(names)
		rules = append(rules, rbacv1.PolicyRule{
			APIGroups:     []string{""},
			Resources:     []string{resource.name},
			ResourceNames: names,
			Verbs:         []string{"get"},
		})
	}
	return rules
}
