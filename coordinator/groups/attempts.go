// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package groups

import (
	"context"
	"fmt"

	"github.com/ai-dynamo/snapshot/api/v1alpha1"
	"github.com/ai-dynamo/snapshot/coordinator/session"
	"github.com/go-logr/logr"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/manager"
)

// The cache indexes the attempts are read by, which NewAttempts registers.
const (
	// uidField indexes both kinds by metadata.uid, which Attempts.get looks
	// up.
	uidField = "metadata.uid"

	// groupContentRefField indexes formed restores by their group content's UID.
	groupContentRefField = "status.groupContentRef.uid"
)

// indexUID returns the index values of an object under uidField.
func indexUID(obj client.Object) []string { return []string{string(obj.GetUID())} }

// indexGroupContentRef returns the UID recorded at formation.
func indexGroupContentRef(obj client.Object) []string {
	restore, ok := obj.(*v1alpha1.PodGroupRestore)
	if !ok || restore.Status.GroupContentRef == nil {
		return nil
	}
	return []string{string(restore.Status.GroupContentRef.UID)}
}

// The kinds of a group resource, which a request names.
const (
	snapshotKind = "PodGroupSnapshot"
	restoreKind  = "PodGroupRestore"
)

// request names one group resource: by kind, namespace and name, for the logs,
// and by UID, which the reconciler reads its attempt by. Once the resource is
// gone, or another UID has taken its name, the UID finds no attempt, and the
// reconciler removes the session.
type request struct {
	kind string
	types.NamespacedName
	uid types.UID
}

// requestFor returns the request of a group resource of kind.
func requestFor(kind string, obj client.Object) request {
	return request{kind: kind, NamespacedName: client.ObjectKeyFromObject(obj), uid: obj.GetUID()}
}

// logger returns log with the values that name req's group resource and
// attempt.
func (req request) logger(log logr.Logger) logr.Logger {
	return log.WithValues("kind", req.kind, "namespace", req.Namespace, "name", req.Name, "attempt", req.uid)
}

// Attempts reads the attempts of the group resources in a manager's cache, by
// UID.
type Attempts struct {
	reader client.Reader
}

// NewAttempts registers the group informers and attempt indexes and returns
// the attempts in mgr's cache. The host calls it before starting the manager
// or building readers such as the Authorizer. Registering all three group
// kinds lets startup wait for them to sync before reading from a strict cache.
func NewAttempts(ctx context.Context, mgr manager.Manager) (*Attempts, error) {
	indexer := mgr.GetFieldIndexer()
	for _, obj := range []client.Object{&v1alpha1.PodGroupSnapshot{}, &v1alpha1.PodGroupRestore{}} {
		if err := indexer.IndexField(ctx, obj, uidField, indexUID); err != nil {
			return nil, fmt.Errorf("index %T by UID: %w", obj, err)
		}
	}
	if err := indexer.IndexField(
		ctx, &v1alpha1.PodGroupRestore{}, groupContentRefField, indexGroupContentRef,
	); err != nil {
		return nil, fmt.Errorf("index the PodGroupRestores by their recorded group content: %w", err)
	}
	groupCache := mgr.GetCache()
	if _, err := groupCache.GetInformer(ctx, &v1alpha1.PodGroupSnapshotContent{}); err != nil {
		return nil, fmt.Errorf("register the PodGroupSnapshotContent informer: %w", err)
	}
	return &Attempts{reader: groupCache}, nil
}

// MemberNodes returns the node of each member of the attempt uid, by member
// ID; a member whose node is not known yet maps to "". It returns an error
// wrapping session.ErrNotFound when the attempt is not known.
func (as *Attempts) MemberNodes(ctx context.Context, uid types.UID) (map[string]string, error) {
	a, err := as.get(ctx, uid)
	if err != nil {
		return nil, err
	}
	return a.nodes, nil
}

// get reads the attempt of the group resource with uid. It returns an error
// wrapping session.ErrNotFound when no group resource has that UID.
func (as *Attempts) get(ctx context.Context, uid types.UID) (*attempt, error) {
	var snapshots v1alpha1.PodGroupSnapshotList
	if err := as.reader.List(ctx, &snapshots, client.MatchingFields{uidField: string(uid)}); err != nil {
		return nil, fmt.Errorf("list the PodGroupSnapshots with UID %s: %w", uid, err)
	}
	if len(snapshots.Items) > 0 {
		a := captureAttempt(&snapshots.Items[0])
		return &a, nil
	}
	var restores v1alpha1.PodGroupRestoreList
	if err := as.reader.List(ctx, &restores, client.MatchingFields{uidField: string(uid)}); err != nil {
		return nil, fmt.Errorf("list the PodGroupRestores with UID %s: %w", uid, err)
	}
	if len(restores.Items) > 0 {
		a := restoreAttempt(&restores.Items[0])
		return &a, nil
	}
	return nil, fmt.Errorf("attempt %s: %w", uid, session.ErrNotFound)
}

// resolveRestoreRanks reads the content needed to create a restore session.
// The attempt remains unranked while the content is missing or mismatched.
func (as *Attempts) resolveRestoreRanks(ctx context.Context, a *attempt) error {
	content := &v1alpha1.PodGroupSnapshotContent{}
	key := client.ObjectKey{Name: a.groupContentRef.Name}
	if err := as.reader.Get(ctx, key, content); err != nil {
		if apierrors.IsNotFound(err) {
			return nil
		}
		return fmt.Errorf("get group content %s for restore %s: %w", key.Name, a.spec.UID, err)
	}
	a.rankRestore(content)
	return nil
}
