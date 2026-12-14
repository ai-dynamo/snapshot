// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package host

import (
	"fmt"
	"net"

	"github.com/ai-dynamo/snapshot/coordinator/session"
	"github.com/go-logr/logr"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/rest"
)

// Config configures Run. The limits are optional and default as server.Config
// says; every other field is required.
type Config struct {
	// RESTConfig reaches the API server as the coordinator's ServiceAccount.
	RESTConfig *rest.Config

	// Node is the name of the node the coordinator runs on. It serves the
	// attempts whose rank-0 member runs there.
	Node string

	// ServiceAccount is the agents' ServiceAccount, whose Pod-bound tokens
	// the coordinator admits.
	ServiceAccount types.NamespacedName

	// Audience is the audience the agents' tokens are issued for.
	Audience string

	// Host is the specific IP address for both listeners, normally the
	// coordinator Pod's IP. It cannot be 0.0.0.0 or ::.
	Host string

	// Port serves agents over TLS and requires an authorized token.
	Port int

	// HealthPort serves /healthz and /readyz separately from the agent listener.
	HealthPort int

	// TLSDir holds tls.crt and tls.key, as mounted from a kubernetes.io/tls
	// Secret. The coordinator reloads these files for new connections.
	TLSDir string

	// MaxBytes, MemberBytes, MaxValue, MaxLibraryValue and MaxLibraryKeys are
	// the session limits of server.Config.
	MaxBytes, MemberBytes     int64
	MaxValue, MaxLibraryValue int
	MaxLibraryKeys            int

	// Log receives what the coordinator logs, its manager included. Only
	// waiting-barrier logs name barriers. No log includes a key, value, or token.
	Log logr.Logger

	// skipNameValidation lets tests run more than one manager in a process.
	skipNameValidation bool
}

// validate reports a missing or malformed field of cfg. server.New checks the
// limits.
func (cfg Config) validate() error {
	switch {
	case cfg.RESTConfig == nil:
		return fmt.Errorf("a coordinator needs the API server's REST config: %w", session.ErrInvalid)
	case cfg.Node == "":
		return fmt.Errorf("a coordinator needs the name of its node: %w", session.ErrInvalid)
	case cfg.ServiceAccount.Namespace == "" || cfg.ServiceAccount.Name == "":
		return fmt.Errorf("a coordinator needs the agents' ServiceAccount: %w", session.ErrInvalid)
	case cfg.Audience == "":
		return fmt.Errorf("a coordinator needs the audience of the agents' tokens: %w", session.ErrInvalid)
	case cfg.TLSDir == "":
		return fmt.Errorf("a coordinator needs the directory of its serving certificate: %w", session.ErrInvalid)
	}
	if ip := net.ParseIP(cfg.Host); ip == nil || ip.IsUnspecified() {
		return fmt.Errorf("a coordinator listens on one IP address, not %q: %w", cfg.Host, session.ErrInvalid)
	}
	for _, port := range []int{cfg.Port, cfg.HealthPort} {
		if port < 1 || port > 65535 {
			return fmt.Errorf("%d is not a port: %w", port, session.ErrInvalid)
		}
	}
	if cfg.Port == cfg.HealthPort {
		return fmt.Errorf("the coordinator's client port and health port must be different: %w", session.ErrInvalid)
	}
	return nil
}
