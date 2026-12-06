// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
)

const agentRoleName = "snapshot-agent-snapshot-stores"

func agentRole() *rbacv1.Role {
	return &rbacv1.Role{ObjectMeta: metav1.ObjectMeta{Namespace: storeNamespace, Name: agentRoleName}}
}

func credentialsSecret(name string) *corev1.Secret {
	return &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Namespace: storeNamespace, Name: name},
		Data:       map[string][]byte{"credentials": []byte("[default]\naws_access_key_id = A\naws_secret_access_key = B\n")},
	}
}

func withAgentAccess(f *storeFixture) {
	f.r.AgentAccess = &AgentStoreAccess{Client: f.c, Reader: f.c, Namespace: storeNamespace, RoleName: agentRoleName}
}

func (f *storeFixture) agentRules(t *testing.T) []rbacv1.PolicyRule {
	t.Helper()
	role := &rbacv1.Role{}
	require.NoError(t, f.c.Get(t.Context(), types.NamespacedName{Namespace: storeNamespace, Name: agentRoleName}, role))
	return role.Rules
}

func s3Referencing(name, secret, configMap string) *snapshotv1alpha1.SnapshotStore {
	store := s3StoreObject(name, time.Unix(100, 0))
	if secret != "" {
		store.Spec.S3.CredentialsSecretRef = &snapshotv1alpha1.SecretKeyReference{Name: secret, Key: "credentials"}
	}
	if configMap != "" {
		store.Spec.S3.CABundleConfigMapRef = &snapshotv1alpha1.ConfigMapKeyReference{Name: configMap, Key: "ca.crt"}
	}
	return store
}

func TestAgentRulesListOnlyTheObjectsThatStoresName(t *testing.T) {
	stores := []snapshotv1alpha1.SnapshotStore{
		*s3Referencing("b", "creds-b", "ca"),
		*s3Referencing("a", "creds-a", "ca"),
		*s3Referencing("c", "creds-a", ""),
		*pvcStoreObject("pvc", time.Unix(1, 0)),
	}

	assert.Equal(t, []rbacv1.PolicyRule{
		{APIGroups: []string{""}, Resources: []string{"secrets"}, ResourceNames: []string{"creds-a", "creds-b"}, Verbs: []string{"get"}},
		{APIGroups: []string{""}, Resources: []string{"configmaps"}, ResourceNames: []string{"ca"}, Verbs: []string{"get"}},
	}, agentStoreRules(stores))
}

func TestAgentRulesDropARuleWhoseListWouldBeEmpty(t *testing.T) {
	assert.Empty(t, agentStoreRules([]snapshotv1alpha1.SnapshotStore{*pvcStoreObject("pvc", time.Unix(1, 0)), *s3Referencing("a", "", "")}),
		"an empty resourceNames list allows every object")
	assert.Equal(t, []rbacv1.PolicyRule{
		{APIGroups: []string{""}, Resources: []string{"configmaps"}, ResourceNames: []string{"ca"}, Verbs: []string{"get"}},
	}, agentStoreRules([]snapshotv1alpha1.SnapshotStore{*s3Referencing("a", "", "ca")}))
}

func TestStoreGetsTheAgentRulesBeforeItIsReady(t *testing.T) {
	f := newStoreFixture(t, s3Referencing("gold", "creds", ""), credentialsSecret("creds"), agentRole())
	withAgentAccess(f)

	f.reconcile(t, "gold")

	assert.Equal(t, metav1.ConditionTrue, f.ready(t, "gold").Status)
	assert.Equal(t, []string{"creds"}, f.agentRules(t)[0].ResourceNames)
}

func TestStoreIsNotReadyWhenTheAgentRulesCannotBeWritten(t *testing.T) {
	f := newStoreFixture(t, s3Referencing("gold", "creds", ""), credentialsSecret("creds"))
	withAgentAccess(f) // the Role does not exist

	_, err := f.r.Reconcile(t.Context(), ctrl.Request{NamespacedName: types.NamespacedName{Name: "gold"}})

	require.Error(t, err)
	store := f.get(t, "gold")
	assert.Empty(t, store.Status.Conditions, "Ready=True waits for the Role")
}

func TestDeletedStoreLeavesTheAgentRules(t *testing.T) {
	f := newStoreFixture(t, s3Referencing("gold", "creds-gold", ""), s3Referencing("silver", "creds-silver", ""),
		credentialsSecret("creds-gold"), credentialsSecret("creds-silver"), agentRole())
	withAgentAccess(f)
	f.reconcile(t, "gold")
	f.reconcile(t, "silver")
	require.Equal(t, []string{"creds-gold", "creds-silver"}, mergedNames(f.agentRules(t)))

	gold := f.get(t, "gold")
	gold.Finalizers = nil
	require.NoError(t, f.c.Update(t.Context(), gold))
	require.NoError(t, f.c.Delete(t.Context(), gold))
	f.reconcile(t, "gold")

	assert.Equal(t, []string{"creds-silver"}, mergedNames(f.agentRules(t)))
}

func TestAgentAccessIsOffWithNoRoleName(t *testing.T) {
	var none *AgentStoreAccess
	require.NoError(t, none.Ensure(context.Background()))
	require.NoError(t, (&AgentStoreAccess{}).Ensure(context.Background()))
}

func TestEnsureLeavesARoleThatAlreadyMatches(t *testing.T) {
	f := newStoreFixture(t, s3Referencing("gold", "creds", ""), credentialsSecret("creds"), agentRole())
	withAgentAccess(f)
	require.NoError(t, f.r.AgentAccess.Ensure(t.Context()))
	before := &rbacv1.Role{}
	require.NoError(t, f.c.Get(t.Context(), client.ObjectKey{Namespace: storeNamespace, Name: agentRoleName}, before))

	require.NoError(t, f.r.AgentAccess.Ensure(t.Context()))

	after := &rbacv1.Role{}
	require.NoError(t, f.c.Get(t.Context(), client.ObjectKey{Namespace: storeNamespace, Name: agentRoleName}, after))
	assert.Equal(t, before.ResourceVersion, after.ResourceVersion, "an unchanged Role is not written")
}

func mergedNames(rules []rbacv1.PolicyRule) []string {
	var names []string
	for _, rule := range rules {
		if rule.Resources[0] == "secrets" {
			names = append(names, rule.ResourceNames...)
		}
	}
	return names
}
