// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"sync"
	"sync/atomic"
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
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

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

	result, err := f.r.Reconcile(t.Context(), ctrl.Request{NamespacedName: types.NamespacedName{Name: "gold"}})

	require.NoError(t, err)
	assert.Positive(t, result.RequeueAfter, "the check runs again")
	assert.Equal(t, metav1.ConditionFalse, f.ready(t, "gold").Status)
	assert.Equal(t, ReasonCredentialsUnavailable, f.ready(t, "gold").Reason)
}

func TestStoresThatNameNoSecretOrConfigMapStayReadyWhenTheAgentRulesCannotBeWritten(t *testing.T) {
	workloadIdentity := s3Referencing("identity", "", "")
	for _, store := range []*snapshotv1alpha1.SnapshotStore{pvcStoreObject("claim-store", baseTime), workloadIdentity} {
		t.Run(store.Name, func(t *testing.T) {
			f := newStoreFixture(t, store) // the Role does not exist
			withAgentAccess(f)

			f.reconcile(t, store.Name)

			assert.Equal(t, metav1.ConditionTrue, f.ready(t, store.Name).Status, "the store needs no grant")
		})
	}
}

func TestAReadyStoreWithNoGrantRetriesAFailedRoleUpdateSoon(t *testing.T) {
	f := newStoreFixture(t, s3Referencing("identity", "", "")) // the Role does not exist
	withAgentAccess(f)

	result, err := f.r.Reconcile(t.Context(), ctrl.Request{NamespacedName: types.NamespacedName{Name: "identity"}})

	require.NoError(t, err)
	assert.Equal(t, metav1.ConditionTrue, f.ready(t, "identity").Status)
	assert.Equal(t, agentRoleRetryInterval, result.RequeueAfter, "the Role is refreshed before the next full check")
}

func TestAPersistentRoleFailureBacksOffTheStoreCheck(t *testing.T) {
	f := newStoreFixture(t, s3Referencing("gold", "creds", ""), credentialsSecret("creds"))
	withAgentAccess(f) // the Role does not exist

	first, err := f.r.Reconcile(t.Context(), ctrl.Request{NamespacedName: types.NamespacedName{Name: "gold"}})
	require.NoError(t, err)
	second, err := f.r.Reconcile(t.Context(), ctrl.Request{NamespacedName: types.NamespacedName{Name: "gold"}})
	require.NoError(t, err)

	assert.Greater(t, second.RequeueAfter, first.RequeueAfter, "the retry delay grows while the Role keeps failing")
}

func TestReadyStoreIsNotReadyAfterTheAgentRulesStopBeingWritable(t *testing.T) {
	f := newStoreFixture(t, s3Referencing("gold", "creds", ""), credentialsSecret("creds"), agentRole())
	withAgentAccess(f)
	f.reconcile(t, "gold")
	require.Equal(t, metav1.ConditionTrue, f.ready(t, "gold").Status)

	require.NoError(t, f.c.Delete(t.Context(), agentRole()))
	f.reconcile(t, "gold")

	assert.Equal(t, metav1.ConditionFalse, f.ready(t, "gold").Status, "a store whose Secret the agent cannot read is not Ready")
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

// A call that listed the stores before another store appeared must not write
// its older rules over the newer ones of a call that ran meanwhile.
func TestEnsureCallsDoNotOverwriteTheRulesOfEachOther(t *testing.T) {
	f := newStoreFixture(t, s3Referencing("a", "creds-a", ""), agentRole())
	var first atomic.Bool
	listed := make(chan struct{})
	wrapped := interceptor.NewClient(f.c.(client.WithWatch), interceptor.Funcs{
		List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
			err := c.List(ctx, list, opts...)
			if _, ok := list.(*snapshotv1alpha1.SnapshotStoreList); ok && first.CompareAndSwap(false, true) {
				close(listed)
				time.Sleep(300 * time.Millisecond)
			}
			return err
		},
	})
	access := &AgentStoreAccess{Client: wrapped, Reader: f.c, Namespace: storeNamespace, RoleName: agentRoleName}

	var calls sync.WaitGroup
	calls.Go(func() { assert.NoError(t, access.Ensure(t.Context())) })
	<-listed
	require.NoError(t, f.c.Create(t.Context(), s3Referencing("b", "creds-b", "")))
	calls.Go(func() { assert.NoError(t, access.Ensure(t.Context())) })
	calls.Wait()

	rules := f.agentRules(t)
	require.Len(t, rules, 1)
	assert.Equal(t, []string{"creds-a", "creds-b"}, rules[0].ResourceNames)
}

func TestStoreThatFailsTheCheckStillDropsTheGrantOfTheSecretItLeft(t *testing.T) {
	old := agentRole()
	old.Rules = []rbacv1.PolicyRule{{
		APIGroups: []string{""}, Resources: []string{"secrets"}, ResourceNames: []string{"old-creds"}, Verbs: []string{"get"},
	}}
	f := newStoreFixture(t, s3Referencing("gold", "new-creds", ""), old)
	withAgentAccess(f) // the Secret new-creds does not exist, so the check fails

	f.reconcile(t, "gold")

	assert.Equal(t, metav1.ConditionFalse, f.ready(t, "gold").Status)
	rules := f.agentRules(t)
	require.Len(t, rules, 1)
	assert.Equal(t, []string{"new-creds"}, rules[0].ResourceNames, "the old Secret is no longer granted")
}

func TestDuplicateStoreStillRefreshesTheAgentRules(t *testing.T) {
	old := agentRole()
	old.Rules = []rbacv1.PolicyRule{{
		APIGroups: []string{""}, Resources: []string{"secrets"}, ResourceNames: []string{"old-creds"}, Verbs: []string{"get"},
	}}
	first := s3Referencing("first", "creds", "")
	second := s3Referencing("second", "other-creds", "")
	second.CreationTimestamp = metav1.NewTime(time.Unix(200, 0))
	f := newStoreFixture(t, first, second, old)
	withAgentAccess(f)

	f.reconcile(t, "second")

	assert.Equal(t, ReasonDuplicateStore, f.ready(t, "second").Reason)
	rules := f.agentRules(t)
	require.Len(t, rules, 1)
	assert.Equal(t, []string{"creds", "other-creds"}, rules[0].ResourceNames, "the old Secret is no longer granted")
}

func TestAStoreThatIsNotReconciledStillGetsTheAgentRules(t *testing.T) {
	f := newStoreFixture(t, pvcStoreObject("default", baseTime), s3Referencing("other", "creds", ""), credentialsSecret("creds"), agentRole())
	withAgentAccess(f)
	f.r.BindingEnabled = false

	f.reconcile(t, "other")

	assert.Empty(t, f.get(t, "other").Status.Conditions, "the store is not reconciled")
	require.NotEmpty(t, f.agentRules(t))
	assert.Equal(t, []string{"creds"}, f.agentRules(t)[0].ResourceNames)
}

func TestAStoreThatIsNotReconciledRetriesAFailedRoleUpdate(t *testing.T) {
	f := newStoreFixture(t, s3Referencing("other", "creds", ""), credentialsSecret("creds")) // the Role does not exist
	withAgentAccess(f)
	f.r.BindingEnabled = false

	_, err := f.r.Reconcile(t.Context(), ctrl.Request{NamespacedName: types.NamespacedName{Name: "other"}})

	require.Error(t, err)
}
