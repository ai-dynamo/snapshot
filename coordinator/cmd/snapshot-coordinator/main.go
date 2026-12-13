// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// Command snapshot-coordinator runs the Snapshot coordinator in its own Pod.
// See [host.Run] and [host.Config] for its lifecycle and requirements.
package main

import (
	"flag"
	"os"

	"github.com/ai-dynamo/snapshot/coordinator/host"
	"github.com/ai-dynamo/snapshot/coordinator/server"
	"github.com/ai-dynamo/snapshot/coordinator/session"
	"github.com/go-logr/logr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
)

// The default agent and health ports on the coordinator Pod's IP.
const (
	defaultPort       = 4224
	defaultHealthPort = 4225
)

func main() {
	cfg, logOpts := bindFlags(flag.CommandLine)
	flag.Parse()
	ctrl.SetLogger(newLogger(logOpts))

	restConfig, err := ctrl.GetConfig()
	if err != nil {
		ctrl.Log.Error(err, "unable to load the API server's configuration")
		os.Exit(1)
	}
	cfg.RESTConfig = restConfig
	cfg.Log = ctrl.Log
	if err := setMemoryLimit(); err != nil {
		ctrl.Log.Error(err, "the coordinator failed")
		os.Exit(1)
	}
	if err := host.Run(ctrl.SetupSignalHandler(), *cfg); err != nil {
		ctrl.Log.Error(err, "the coordinator failed")
		os.Exit(1)
	}
}

// newLogger returns the logger that the logging options configure.
func newLogger(opts *zap.Options) logr.Logger { return zap.New(zap.UseFlagOptions(opts)) }

// bindFlags defines the coordinator's flags on fs, controller-runtime's zap
// flags included, and returns the Config and the logging options they set once
// fs has parsed them. The API server's configuration comes from
// controller-runtime. The logging options default to zap's production mode,
// which logs a malformed logging call instead of panicking, and logs no V(1)
// line.
func bindFlags(fs *flag.FlagSet) (*host.Config, *zap.Options) {
	cfg := &host.Config{}
	fs.StringVar(&cfg.Node, "node-name", "",
		"The node the coordinator Pod runs on, from spec.nodeName. Required.")
	fs.StringVar(&cfg.ServiceAccount.Namespace, "agent-namespace", "",
		"The namespace of the ServiceAccount whose agent tokens the coordinator admits. Required.")
	fs.StringVar(&cfg.ServiceAccount.Name, "agent-service-account", "",
		"The name of the ServiceAccount whose agent tokens the coordinator admits. Required.")
	fs.StringVar(&cfg.Audience, "token-audience", "",
		"The audience of the agents' ServiceAccount tokens. Required.")
	fs.StringVar(&cfg.Host, "listen-address", "",
		"The coordinator Pod IP for agent connections and health probes. A specific address is required.")
	fs.IntVar(&cfg.Port, "port", defaultPort, "The port agents connect to, over TLS.")
	fs.IntVar(&cfg.HealthPort, "health-port", defaultHealthPort,
		"The port of the health endpoint, which serves /healthz and /readyz.")
	fs.StringVar(&cfg.TLSDir, "tls-cert-dir", "",
		"The directory that holds the serving certificate, tls.crt, and its key, tls.key, "+
			"which are served to new connections when they change. Required.")
	fs.Int64Var(&cfg.MaxBytes, "max-memory-bytes", server.DefaultMaxBytes,
		"The byte limit for all session data reservations and, separately, for all control reservations. "+
			"It must fit the data of a one-member session and the control bucket of a 256-member session.")
	fs.Int64Var(&cfg.MemberBytes, "member-bytes", session.DefaultMemberBytes,
		"The memory, in bytes, each member reserves in its session's Snapshot bucket.")
	fs.IntVar(&cfg.MaxValue, "max-value-bytes", session.MaxValue,
		"The largest value an agent may write to a session.")
	fs.IntVar(&cfg.MaxLibraryValue, "max-library-value-bytes", session.MaxLibraryValue,
		"The largest value a communication library may write to a session.")
	fs.IntVar(&cfg.MaxLibraryKeys, "max-library-keys", session.MaxLibraryKeys,
		"How many keys communication libraries may write to each session, deleted ones included.")
	logOpts := &zap.Options{}
	logOpts.BindFlags(fs)
	return cfg, logOpts
}
