# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

{{/*
Expand the name of the chart.
*/}}
{{- define "snapshot.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/*
Create a default fully qualified app name.
We truncate at 63 chars because some Kubernetes name fields are limited to this (by the DNS naming spec).
If release name contains chart name it will be used as a full name.
*/}}
{{- define "snapshot.fullname" -}}
{{- if .Values.fullnameOverride }}
{{- .Values.fullnameOverride | trunc 63 | trimSuffix "-" }}
{{- else }}
{{- $name := default .Chart.Name .Values.nameOverride }}
{{- if contains $name .Release.Name }}
{{- .Release.Name | trunc 63 | trimSuffix "-" }}
{{- else }}
{{- printf "%s-%s" .Release.Name $name | trunc 63 | trimSuffix "-" }}
{{- end }}
{{- end }}
{{- end }}

{{/*
Create chart name and version as used by the chart label.
*/}}
{{- define "snapshot.chart" -}}
{{- printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/*
Common labels
*/}}
{{- define "snapshot.labels" -}}
helm.sh/chart: {{ include "snapshot.chart" . }}
{{ include "snapshot.selectorLabels" . }}
{{- if .Chart.AppVersion }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
{{- end }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end }}

{{/*
Selector labels
*/}}
{{- define "snapshot.selectorLabels" -}}
app.kubernetes.io/name: {{ include "snapshot.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end }}

{{/*
Create the name of the agent service account to use
*/}}
{{- define "snapshot.serviceAccountName" -}}
{{- if .Values.serviceAccount.create }}
{{- default (include "snapshot.fullname" . ) .Values.serviceAccount.name }}
{{- else }}
{{- default "default" .Values.serviceAccount.name }}
{{- end }}
{{- end }}

{{/*
Name of the operator service account.
*/}}
{{- define "snapshot.operatorServiceAccountName" -}}
{{- printf "%s-operator" (include "snapshot.fullname" .) }}
{{- end }}

{{/*
Name of the coordinator and its ServiceAccount and RBAC.
*/}}
{{- define "snapshot.coordinatorName" -}}
{{- printf "%s-coordinator" (include "snapshot.fullname" .) -}}
{{- end }}

{{/*
Name of the Role that lets the agent read the Secrets and ConfigMaps that
stores name. The operator keeps its rules.
*/}}
{{- define "snapshot.agentStoreAccessRoleName" -}}
{{- printf "%s-agent-snapshot-stores" (include "snapshot.fullname" .) }}
{{- end }}

{{/*
Use the same agent image for the agent, coordinator, and cuinterpose installer.
*/}}
{{- define "snapshot.agentImage" -}}
{{- printf "%s:%s" .Values.image.agent.repository (.Values.image.agent.tag | default .Chart.AppVersion) -}}
{{- end }}

{{/*
Node affinity for the agent and coordinator. Each non-empty required node
selector term includes the supported architectures, since terms are ORed.
An empty or null term matches no nodes and stays empty.
*/}}
{{- define "snapshot.agentNodeAffinity" -}}
{{- $affinity := .Values.daemonset.affinity | default dict -}}
{{- $nodeAffinity := deepCopy ($affinity.nodeAffinity | default dict) -}}
{{- $required := $nodeAffinity.requiredDuringSchedulingIgnoredDuringExecution | default dict -}}
{{- $architecture := dict "key" "kubernetes.io/arch" "operator" "In" "values" (list "amd64" "arm64") -}}
{{- $terms := list -}}
{{- range $required.nodeSelectorTerms -}}
{{- $term := . | default dict -}}
{{- if or $term.matchExpressions $term.matchFields -}}
{{- $term = set $term "matchExpressions" (prepend ($term.matchExpressions | default list) $architecture) -}}
{{- end -}}
{{- $terms = append $terms $term -}}
{{- end -}}
{{- $_ := set $required "nodeSelectorTerms" ($terms | default (list (dict "matchExpressions" (list $architecture)))) -}}
{{- $_ = set $nodeAffinity "requiredDuringSchedulingIgnoredDuringExecution" $required -}}
{{- toYaml $nodeAffinity -}}
{{- end }}

{{/* The agent also keeps its Pod affinity and anti-affinity. */}}
{{- define "snapshot.agentAffinity" -}}
{{- $affinity := deepCopy (.Values.daemonset.affinity | default dict) -}}
{{- $_ := set $affinity "nodeAffinity" (include "snapshot.agentNodeAffinity" . | fromYaml) -}}
{{- toYaml $affinity -}}
{{- end }}

{{/*
Convert a Kubernetes quantity to bytes, or empty when it is not a form we parse.
*/}}
{{- define "snapshot.quantityBytes" -}}
{{- $q := . | toString -}}
{{- if hasSuffix "Ki" $q }}{{ mulf (trimSuffix "Ki" $q | float64) 1024 | int64 }}
{{- else if hasSuffix "Mi" $q }}{{ mulf (trimSuffix "Mi" $q | float64) 1048576 | int64 }}
{{- else if hasSuffix "Gi" $q }}{{ mulf (trimSuffix "Gi" $q | float64) 1073741824 | int64 }}
{{- else if hasSuffix "Ti" $q }}{{ mulf (trimSuffix "Ti" $q | float64) 1099511627776 | int64 }}
{{- else if hasSuffix "Pi" $q }}{{ mulf (trimSuffix "Pi" $q | float64) 1125899906842624 | int64 }}
{{- else if hasSuffix "Ei" $q }}{{ mulf (trimSuffix "Ei" $q | float64) 1152921504606846976 | int64 }}
{{- else if hasSuffix "k" $q }}{{ mulf (trimSuffix "k" $q | float64) 1000 | int64 }}
{{- else if hasSuffix "M" $q }}{{ mulf (trimSuffix "M" $q | float64) 1000000 | int64 }}
{{- else if hasSuffix "G" $q }}{{ mulf (trimSuffix "G" $q | float64) 1000000000 | int64 }}
{{- else if hasSuffix "T" $q }}{{ mulf (trimSuffix "T" $q | float64) 1000000000000 | int64 }}
{{- else if hasSuffix "P" $q }}{{ mulf (trimSuffix "P" $q | float64) 1000000000000000 | int64 }}
{{- else if hasSuffix "E" $q }}{{ mulf (trimSuffix "E" $q | float64) 1000000000000000000 | int64 }}
{{- else if regexMatch "^[0-9]+(\\.[0-9]+)?[eE][+-]?[0-9]+$" $q }}{{ $q | float64 | int64 }}
{{- else if regexMatch "^[0-9]+$" $q }}{{ $q }}
{{- end }}
{{- end }}

{{/*
The staging sizeLimit, lowered to leave the agent room to survive filling it.
Sizing is in docs/operate/configure-storage.md. Falls back when pageBroker.staging is
explicitly null, as helm upgrade --reuse-values leaves it.
*/}}
{{- define "snapshot.stagingSizeLimit" -}}
{{- $configured := ((.Values.pageBroker).staging | default dict).sizeLimit | default "56Gi" -}}
{{- /* Both containers write this volume — the agent on checkpoint, PageBroker
       on staged restore — and the pages charge to whichever wrote them, so the
       smaller limit is the one that has to hold. */ -}}
{{- $limitBytes := "" -}}
{{- range $container := list (((.Values.daemonset).resources).limits).memory (((.Values.pageBroker).resources).limits).memory -}}
{{- if $container -}}
{{- $bytes := include "snapshot.quantityBytes" $container -}}
{{- if $bytes -}}
{{- if or (not $limitBytes) (lt (int64 $bytes) (int64 $limitBytes)) }}{{- $limitBytes = $bytes -}}{{- end -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- $configuredBytes := include "snapshot.quantityBytes" $configured -}}
{{- if or (not $limitBytes) (not $configuredBytes) -}}
{{- $configured -}}
{{- else -}}
{{- /* Reserve 8Gi for the agent process and CRIU, or an eighth of a smaller limit. */ -}}
{{- $reserve := min (include "snapshot.quantityBytes" "8Gi" | int64) (div (int64 $limitBytes) 8) -}}
{{- $maxBytes := sub (int64 $limitBytes) $reserve -}}
{{- if le (int64 $configuredBytes) $maxBytes }}{{ $configured }}{{ else }}{{ $maxBytes }}{{ end -}}
{{- end -}}
{{- end }}

{{/*
Fail fast on unsupported runtime.type values. Called once from daemonset.yaml.
*/}}
{{- define "snapshot.validateRuntime" -}}
{{- if not (has .Values.runtime.type (list "containerd" "crio")) }}
{{- fail (printf "runtime.type must be 'containerd' or 'crio', got %q" .Values.runtime.type) }}
{{- end }}
{{- if and .Values.runtime.storageDir (not (hasPrefix "/" .Values.runtime.storageDir)) }}
{{- fail (printf "runtime.storageDir must be an absolute path, got %q" .Values.runtime.storageDir) }}
{{- end }}
{{- end }}

{{/*
Resolve the runtime socket path. Uses .Values.runtime.socketPath when set,
otherwise falls back to the per-runtime default.
*/}}
{{- define "snapshot.runtimeSocket" -}}
{{- if .Values.runtime.socketPath }}
{{- .Values.runtime.socketPath }}
{{- else if eq .Values.runtime.type "crio" }}
{{- "/var/run/crio/crio.sock" }}
{{- else }}
{{- "/run/containerd/containerd.sock" }}
{{- end }}
{{- end }}

{{/*
Host directory holding per-container storage (overlay upperdirs the agent
reads for rootfs-diff capture, and CRI-O config.json fallback).
*/}}
{{- define "snapshot.runtimeStorageDir" -}}
{{- if .Values.runtime.storageDir }}
{{- .Values.runtime.storageDir }}
{{- else if eq .Values.runtime.type "crio" }}
{{- "/var/lib/containers" }}
{{- else }}
{{- "/var/lib/containerd" }}
{{- end }}
{{- end }}

{{- define "snapshot.pageBrokerControlPath" -}}/pagebroker/control{{- end -}}
{{- define "snapshot.pageBrokerStagingPath" -}}/pagebroker/staging{{- end -}}

{{/* Name of the ConfigMap the operator writes PageBroker's resolved S3
     configuration into (operator/cmd/manager/pagebroker_storage_config.go).
     Referenced from the DaemonSet volume, the operator Deployment's args and
     its RBAC Role's resourceNames: keep all three in sync through this define
     rather than spelling the name out independently in each. */}}
{{- define "snapshot.pageBrokerS3ConfigName" -}}
{{- printf "%s-pagebroker-storage-config" (include "snapshot.fullname" .) -}}
{{- end -}}

{{/* Directory and file the S3 CA bundle (storage.s3.caBundleConfigMapRef) is
     mounted at, shared by PageBroker and the operator. */}}
{{- define "snapshot.s3CABundleMountDir" -}}/etc/snapshot-s3-ca{{- end -}}
{{- define "snapshot.s3CABundlePath" -}}
{{- printf "%s/%s" (include "snapshot.s3CABundleMountDir" .) (required "storage.s3.caBundleConfigMapKey is required with storage.s3.caBundleConfigMapRef" .Values.storage.s3.caBundleConfigMapKey) -}}
{{- end -}}

{{/* Where PageBroker reads the Model Streamer tuning file (pageBroker.transferEngine.modelStreamer). */}}
{{- define "snapshot.modelStreamerMountDir" -}}/etc/snapshot-model-streamer{{- end -}}

{{/* Rolls the operator and PageBroker when the values behind storage.yaml and
     pagebroker-s3.yaml change, so an upgrade doesn't leave either running on
     stale config. Hashes the raw values rather than including configmap.yaml,
     which would re-run its required()/fail() checks from this context and
     misattribute their errors to the including template. Includes the
     rendered stagingSizeLimit, not just pageBroker.staging.sizeLimit: the
     default stagingBytes is derived from it together with both containers'
     memory limits, so a change to either limit must also roll both. The default
     store name is left out because only the operator reads it. */}}
{{- define "snapshot.operatorConfigChecksum" -}}
{{- $storage := omit .Values.storage "defaultStoreName" "nodeCache" -}}
{{- $_ := set $storage "nodeCache" (omit (.Values.storage.nodeCache | default dict) "maxStoreFills") -}}
{{- toYaml (dict "storage" $storage "pageBrokerS3" .Values.pageBroker.s3 "modelStreamer" .Values.pageBroker.transferEngine.modelStreamer "stagingSizeLimit" (include "snapshot.stagingSizeLimit" .)) | sha256sum -}}
{{- end -}}
{{- define "snapshot.modelStreamerConfigPath" -}}{{ include "snapshot.modelStreamerMountDir" . }}/model-streamer.json{{- end -}}

{{/* Rolls the agent when the values behind its config.yaml change. The agent
     reads that file once at startup, so without this a helm upgrade that only
     changes one of them updates the ConfigMap and leaves every running agent
     on the old setting. Hashes the raw values for the reason given above, and
     stays apart from operatorConfigChecksum so that an agent-only setting does
     not restart the operator. storage.nodeCache.enabled, the one other value
     config.yaml renders, already changes the pod template. */}}
{{- define "snapshot.agentConfigChecksum" -}}
{{- $cache := dict -}}
{{- if include "snapshot.nodeCacheManaged" . -}}
{{- $cache = dict "maxSize" .Values.storage.nodeCache.maxSize "fillTimeout" (get .Values.storage.nodeCache "fillTimeout" | default "2h") -}}
{{- end -}}
{{- toYaml (dict "config" .Values.config "restoreMode" .Values.pageBroker.restoreMode "nodeCache" $cache) | sha256sum -}}
{{- end -}}

{{/* PageBroker's S3 limits object: the configured limits, with the staging
     volume cap as stagingBytes unless one was given. Values pass through
     int64 so floats never reach the rendered YAML. */}}
{{- define "snapshot.pageBrokerS3Limits" -}}
{{- $limits := dict -}}
{{- range $key, $value := ((.Values.pageBroker.s3 | default dict).limits | default dict) -}}
{{- $_ := set $limits $key (int64 $value) -}}
{{- end -}}
{{- if not (hasKey $limits "stagingBytes") -}}
{{- $staging := include "snapshot.quantityBytes" (include "snapshot.stagingSizeLimit" .) -}}
{{- if not $staging -}}
{{- fail (printf "pageBroker.staging.sizeLimit %q is not a byte quantity the chart can read" (include "snapshot.stagingSizeLimit" .)) -}}
{{- end -}}
{{- if le (int64 $staging) 0 -}}
{{- fail "pageBroker.staging.sizeLimit must be at least one byte" -}}
{{- end -}}
{{- /* PageBroker rejects a stagingBytes above 1 TiB. */ -}}
{{- $_ := set $limits "stagingBytes" (min (int64 $staging) (int64 1099511627776)) -}}
{{- end -}}
{{- toYaml $limits -}}
{{- end -}}

{{/* Non-empty when S3 credentials come from storage.s3.credentialEndpoint. */}}
{{- define "snapshot.s3CredentialEndpointEnabled" -}}
{{- if and (eq .Values.storage.type "s3") .Values.storage.s3.credentialEndpoint.url -}}true{{- end -}}
{{- end -}}

{{/* The certificate file PageBroker's image trusts by default. The reader used
     on restore applies storage.s3.caBundleConfigMapRef to its S3 requests only
     and takes the trust for its credential request from this file, so the
     bundle is also mounted here when a credential endpoint is set. */}}
{{- define "snapshot.pageBrokerSystemCABundlePath" -}}/etc/ssl/certs/ca-certificates.crt{{- end -}}

{{/* Directory the projected service-account token for
     storage.s3.credentialEndpoint is mounted at, in PageBroker and the operator. */}}
{{- define "snapshot.s3IdentityTokenMountDir" -}}/var/run/secrets/snapshot/s3-identity{{- end -}}

{{/* Variables the S3 clients' default credential chain reads to present the
     projected token to the credential endpoint. */}}
{{- define "snapshot.s3CredentialEndpointEnv" -}}
- name: AWS_CONTAINER_CREDENTIALS_FULL_URI
  value: {{ .Values.storage.s3.credentialEndpoint.url | quote }}
- name: AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE
  value: {{ printf "%s/token" (include "snapshot.s3IdentityTokenMountDir" .) | quote }}
{{- end -}}

{{- define "snapshot.s3IdentityTokenVolumeMount" -}}
- name: s3-identity-token
  mountPath: {{ include "snapshot.s3IdentityTokenMountDir" . }}
  readOnly: true
{{- end -}}

{{/* kubelet rotates the projected token before it expires, and the clients
     read the file again on every credential refresh. */}}
{{- define "snapshot.s3IdentityTokenVolume" -}}
- name: s3-identity-token
  projected:
    sources:
      - serviceAccountToken:
          path: token
          expirationSeconds: {{ .Values.storage.s3.credentialEndpoint.tokenExpirationSeconds | int }}
          audience: {{ .Values.storage.s3.credentialEndpoint.tokenAudience | quote }}
{{- end -}}

{{/* Fails the render on S3 settings PageBroker would refuse at startup. */}}
{{- define "snapshot.validateS3Settings" -}}
{{- /* The limits reach PageBroker with every storage.type. */ -}}
{{- $allowed := list "transactionSeconds" "stagingBytes" "activeTransactions" "uploadPartBytes" "uploadBufferBytes" "uploadActiveFiles" "requestSeconds" "uploadRequestRetries" "uploadConnectSeconds" -}}
{{- $limits := ((.Values.pageBroker.s3 | default dict).limits | default dict) -}}
{{- range $key, $_ := $limits -}}
{{- if not (has $key $allowed) -}}
{{- fail (printf "pageBroker.s3.limits.%s is not a PageBroker S3 limit" $key) -}}
{{- end -}}
{{- end -}}
{{- if eq .Values.storage.type "s3" -}}
{{- $s3 := .Values.storage.s3 -}}
{{- if $s3.credentialEndpoint.url -}}
{{- if $s3.credentialsSecretRef -}}
{{- fail "storage.s3.credentialEndpoint.url and storage.s3.credentialsSecretRef are two credential sources; set one" -}}
{{- end -}}
{{- if not (hasPrefix "https://" ($s3.credentialEndpoint.url | lower)) -}}
{{- fail "storage.s3.credentialEndpoint.url must be an https URL" -}}
{{- end -}}
{{- if not $s3.credentialEndpoint.tokenAudience -}}
{{- fail "storage.s3.credentialEndpoint.tokenAudience is required with storage.s3.credentialEndpoint.url: a token without an audience is also valid for the Kubernetes API" -}}
{{- end -}}
{{- if lt ($s3.credentialEndpoint.tokenExpirationSeconds | int) 600 -}}
{{- fail "storage.s3.credentialEndpoint.tokenExpirationSeconds must be at least 600" -}}
{{- end -}}
{{- end -}}
{{- $addressing := $s3.addressing | default "" -}}
{{- if not (has $addressing (list "" "path" "virtual")) -}}
{{- fail (printf "storage.s3.addressing must be \"path\" or \"virtual\", got %q" $addressing) -}}
{{- end -}}
{{- if and (not $s3.allowHttp) (hasPrefix "http://" ($s3.endpoint | default "" | lower)) -}}
{{- fail "storage.s3.endpoint is plain http; set storage.s3.allowHttp=true to accept it" -}}
{{- end -}}
{{- $activeTransactions := int64 8 -}}
{{- if hasKey $limits "activeTransactions" -}}
{{- $activeTransactions = int64 $limits.activeTransactions -}}
{{- end -}}
{{- if ge $activeTransactions (int64 .Values.pageBroker.maxConcurrentRequests) -}}
{{- fail "pageBroker.s3.limits.activeTransactions must be below pageBroker.maxConcurrentRequests" -}}
{{- end -}}
{{- end -}}
{{- end -}}

{{/* Driver access shared by the agent and PageBroker. */}}
{{- define "snapshot.nvidiaEnvironment" -}}
- name: NVIDIA_VISIBLE_DEVICES
  value: all
- name: NVIDIA_DRIVER_CAPABILITIES
  value: compute,utility
{{- end -}}

{{/* The coordinator of pod groups (podGroups.enabled), a DaemonSet on the
     Pod network.

     The TLS contract is the mounted files, the same in every mode, so neither
     the coordinator nor the agent knows who made them:
       - the coordinator serves tls.crt and tls.key from the serving Secret,
         mounted at snapshot.coordinatorTLSDir;
       - the agent trusts ca.crt, the trust bundle's key, for the server name.
     By default the operator issues all three (snapshot.coordinatorBuiltInIssuer):
     the CA Secret that only it reads, the serving Secret and the trust bundle
     ConfigMap, in the release's namespace. Setting any coordinator.tls value
     but trust.key brings your own instead, and gives the operator neither the
     issuer's flags nor its RBAC.

     How an agent reaches the coordinator of a group, for the agent's side:
       - Address: tls://<coordinator Pod IP on the rank-0 member's node>:<coordinator.port>.
       - Server name: snapshot.coordinatorServerName, passed to the agent as a
         flag.
       - CA: the selected trust bundle's key, the built-in ConfigMap's ca.crt
         or coordinator.tls.trust's key, mounted at
         /etc/snapshot-coordinator/ca/ca.crt.
       - Token: a projected ServiceAccount token for
         snapshot.coordinatorTokenAudience, with expirationSeconds: 3600, at
         /var/run/secrets/snapshot-coordinator/token. For a held session,
         the coordinator checks that the member runs on the agent's node.
         An agent reconnecting to a missing session gets read-only access. */}}

{{/* The label selector of the coordinator Pods, as the coordinator DaemonSet selects
     them: snapshot.selectorLabels and the coordinator's component label, in the
     comma-separated form of an --coordinator-selector flag. Read line by line, so
     a value is never reparsed as a YAML number. */}}
{{- define "snapshot.coordinatorPodSelector" -}}
{{- $pairs := list -}}
{{- range $line := splitList "\n" (include "snapshot.selectorLabels" .) -}}
{{- $kv := splitList ": " $line -}}
{{- if eq (len $kv) 2 -}}
{{- $pairs = append $pairs (printf "%s=%s" (first $kv) (last $kv)) -}}
{{- end -}}
{{- end -}}
{{- $pairs = append $pairs "app.kubernetes.io/component=snapshot-coordinator" -}}
{{- join "," $pairs -}}
{{- end -}}

{{/* The name the coordinators' serving certificate carries, which agents
     verify. It is never resolved. */}}
{{- define "snapshot.coordinatorServerName" -}}
{{- .Values.coordinator.tls.serverName | default (printf "%s-coordinator.%s" (include "snapshot.fullname" .) .Release.Namespace) | lower -}}
{{- end -}}

{{/* The audience of the agents' tokens, which the coordinator admits. Its own
     name, so it does not change with coordinator.tls.serverName. */}}
{{- define "snapshot.coordinatorTokenAudience" -}}
{{- printf "%s-coordinator.%s" (include "snapshot.fullname" .) .Release.Namespace -}}
{{- end -}}

{{/* The resources the operator's built-in issuer writes. Referenced from the
     operator's flags, its RBAC Role's resourceNames, and the volumes. */}}
{{- define "snapshot.coordinatorCASecretName" -}}
{{- printf "%s-coordinator-ca" (include "snapshot.fullname" .) -}}
{{- end -}}
{{- define "snapshot.coordinatorTLSSecretName" -}}
{{- printf "%s-coordinator-tls" (include "snapshot.fullname" .) -}}
{{- end -}}
{{- define "snapshot.coordinatorCABundleName" -}}
{{- printf "%s-coordinator-ca-bundle" (include "snapshot.fullname" .) -}}
{{- end -}}

{{/* "true" when the operator issues the coordinator's certificate, empty when
     you bring your own. */}}
{{- define "snapshot.coordinatorBuiltInIssuer" -}}
{{- $tls := .Values.coordinator.tls -}}
{{- if not (or $tls.serving.secretName $tls.trust.configMapName $tls.trust.secretName $tls.serverName) -}}
true
{{- end -}}
{{- end -}}

{{/* The Secret whose tls.crt and tls.key the coordinator serves. */}}
{{- define "snapshot.coordinatorServingSecretName" -}}
{{- .Values.coordinator.tls.serving.secretName | default (include "snapshot.coordinatorTLSSecretName" .) -}}
{{- end -}}

{{/* Where the coordinator reads tls.crt and tls.key. */}}
{{- define "snapshot.coordinatorTLSDir" -}}/etc/snapshot-coordinator/tls{{- end -}}

{{/* The sizeLimit in bytes of the coordinator's /tmp tmpfs. It holds the
     control buckets' file store and a 64 MiB margin for JetStream's own files.
     Writes past the sizeLimit fail. */}}
{{- define "snapshot.coordinatorTmpSizeLimit" -}}
{{- $jetStreamMargin := 67108864 -}}
{{- add (int64 .Values.coordinator.maxMemoryBytes) $jetStreamMargin -}}
{{- end -}}

{{/* The coordinator Pod's health probe port. */}}
{{- define "snapshot.coordinatorHealthPort" -}}4225{{- end -}}

{{/* Fails the render on a coordinator setting that is mixed or ambiguous.
     Called once from coordinator-daemonset.yaml, with podGroups.enabled. */}}
{{- define "snapshot.validateCoordinator" -}}
{{- $name := include "snapshot.coordinatorName" . -}}
{{- if eq (include "snapshot.serviceAccountName" .) $name -}}
{{- fail (printf "serviceAccount.name %q is reserved for the coordinator: name a different agent ServiceAccount" $name) -}}
{{- end -}}
{{- $c := .Values.coordinator -}}
{{- $tls := $c.tls -}}
{{- $healthPort := include "snapshot.coordinatorHealthPort" . | int64 -}}
{{- if eq (int64 $c.port) $healthPort -}}
{{- fail (printf "coordinator.port %d is reserved for health probes" $healthPort) -}}
{{- end -}}
{{- if and $tls.trust.configMapName $tls.trust.secretName -}}
{{- fail "coordinator.tls.trust: set configMapName or secretName, not both" -}}
{{- end -}}
{{- $trust := or $tls.trust.configMapName $tls.trust.secretName -}}
{{- if and $tls.serving.secretName (not $trust) -}}
{{- fail "coordinator.tls.serving.secretName needs the CA bundle agents trust: set coordinator.tls.trust.configMapName or coordinator.tls.trust.secretName" -}}
{{- end -}}
{{- if and $trust (not $tls.serving.secretName) -}}
{{- fail "coordinator.tls.trust needs the Secret the coordinator serves: set coordinator.tls.serving.secretName" -}}
{{- end -}}
{{- if and $tls.serverName (not $tls.serving.secretName) -}}
{{- fail "coordinator.tls.serverName names your own serving certificate: set it with coordinator.tls.serving.secretName and coordinator.tls.trust" -}}
{{- end -}}
{{- if and (include "snapshot.coordinatorBuiltInIssuer" .) (ne $tls.trust.key "ca.crt") -}}
{{- fail "coordinator.tls.trust.key names the key of your own trust bundle: set it with coordinator.tls.trust.configMapName or coordinator.tls.trust.secretName" -}}
{{- end -}}
{{- /* One writer per resource: your own resources must not be the ones the
       operator's issuer writes, which an issuer still running, or enabled
       again later, would overwrite. */ -}}
{{- $builtInSecrets := list (include "snapshot.coordinatorCASecretName" .) (include "snapshot.coordinatorTLSSecretName" .) -}}
{{- $builtInBundle := include "snapshot.coordinatorCABundleName" . -}}
{{- range $path, $name := dict "coordinator.tls.serving.secretName" $tls.serving.secretName "coordinator.tls.trust.secretName" $tls.trust.secretName -}}
{{- if has $name $builtInSecrets -}}
{{- fail (printf "%s %q is a Secret the operator issues: name your own Secret" $path $name) -}}
{{- end -}}
{{- end -}}
{{- if eq $tls.trust.configMapName $builtInBundle -}}
{{- fail (printf "coordinator.tls.trust.configMapName %q is the ConfigMap the operator issues: name your own ConfigMap" $tls.trust.configMapName) -}}
{{- end -}}
{{- if and (eq .Values.storage.type "s3") (include "snapshot.coordinatorBuiltInIssuer" .) -}}
{{- $s3 := .Values.storage.s3 -}}
{{- if eq $s3.caBundleConfigMapRef $builtInBundle -}}
{{- fail (printf "storage.s3.caBundleConfigMapRef %q is the ConfigMap the operator issues: name your own ConfigMap" $s3.caBundleConfigMapRef) -}}
{{- end -}}
{{- if has $s3.credentialsSecretRef $builtInSecrets -}}
{{- fail (printf "storage.s3.credentialsSecretRef %q is a Secret the operator issues: name your own Secret" $s3.credentialsSecretRef) -}}
{{- end -}}
{{- end -}}
{{- if $tls.serverName -}}
{{- $serverName := include "snapshot.coordinatorServerName" . -}}
{{- if regexMatch "^[0-9]+(\\.[0-9]+){3}$" $serverName -}}
{{- fail (printf "coordinator.tls.serverName %q is an IP address: agents verify a DNS name" $tls.serverName) -}}
{{- end -}}
{{- if or (gt (len $serverName) 253) (not (regexMatch "^[a-z0-9]([-a-z0-9]*[a-z0-9])?(\\.[a-z0-9]([-a-z0-9]*[a-z0-9])?)*$" $serverName)) -}}
{{- fail (printf "coordinator.tls.serverName %q is not a DNS name" $tls.serverName) -}}
{{- end -}}
{{- end -}}
{{- end -}}

{{/*
Fixed mount path of the node cache in the agent and PageBroker containers.
The agent and the privileged mount helper pin the same path.
*/}}
{{- define "snapshot.nodeCacheMountPath" -}}
/node-cache
{{- end -}}

{{/*
Node directory of the node cache. Fails when the cache is enabled without an
absolute, normalized path, so a typo cannot mount an unintended directory.
*/}}
{{- define "snapshot.nodeCacheHostPath" -}}
{{- $path := .Values.storage.nodeCache.path | toString -}}
{{- if or (not (hasPrefix "/" $path)) (ne (clean $path) $path) (eq $path "/") -}}
{{- fail (printf "storage.nodeCache.path must be an absolute path to a directory when storage.nodeCache.enabled is true, got %q" $path) -}}
{{- end -}}
{{- $path -}}
{{- end -}}

{{/* Volume name of a listed claim. A claim name may be longer than a volume
     name, so the volume is named by a digest of it. */}}
{{- define "snapshot.pvcClaimVolumeName" -}}
{{- printf "claim-%s" (sha256sum . | trunc 16) -}}
{{- end -}}

{{/* Mount path of a listed claim: (dict "root" $ "claimName" $name). */}}
{{- define "snapshot.pvcClaimMountPath" -}}
{{- printf "%s/.claims/%s" .root.Values.storage.pvc.basePath .claimName -}}
{{- end -}}

{{/* Fails the render on a claim list the pods could not mount. A claim that
     does not exist or is not bound is refused only when the cluster can be
     read, so `helm template` and a client-side dry run skip that part. */}}
{{- define "snapshot.validatePVCClaimNames" -}}
{{- $names := .Values.storage.pvc.claimNames | default list -}}
{{- range $names -}}
{{- if and (eq $.Values.storage.type "pvc") (eq . $.Values.storage.pvc.name) -}}
{{- fail (printf "storage.pvc.claimNames cannot contain storage.pvc.name (%q): the claim is already mounted at %s" . $.Values.storage.pvc.basePath) -}}
{{- end -}}
{{- end -}}
{{- if $names -}}
{{- if ne .Values.storage.pvc.basePath "/checkpoints" -}}
{{- fail "storage.pvc.basePath must be /checkpoints with storage.pvc.claimNames: the agent reads the listed claims below /checkpoints" -}}
{{- end -}}
{{- $claims := lookup "v1" "PersistentVolumeClaim" .Release.Namespace "" -}}
{{- if hasKey $claims "items" -}}
{{- $phases := dict -}}
{{- range $claims.items -}}
{{- $_ := set $phases .metadata.name ((.status | default dict).phase | default "") -}}
{{- end -}}
{{- range $names -}}
{{- if not (hasKey $phases .) -}}
{{- fail (printf "storage.pvc.claimNames: claim %q does not exist in namespace %q" . $.Release.Namespace) -}}
{{- end -}}
{{- if ne (get $phases .) "Bound" -}}
{{- fail (printf "storage.pvc.claimNames: claim %q in namespace %q is not bound" . $.Release.Namespace) -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- end -}}

{{/* Scale a decimal as digits. Intermediate digit products fit int64. This
     avoids float rounding at the byte and duration limits. exact refuses
     fractional bytes; durations truncate fractional nanoseconds as Go does. */}}
{{- define "snapshot.nodeCacheScaledNumber" -}}
{{- $parts := splitList "." .number -}}
{{- $digits := first $parts -}}
{{- $scale := 0 -}}
{{- if eq (len $parts) 2 -}}
{{- $scale = len (last $parts) -}}
{{- $digits = printf "%s%s" $digits (last $parts) -}}
{{- end -}}
{{- $scale = sub $scale (.exponent | default 0) -}}
{{- $factor := int64 (.factor | default 1) -}}
{{- range until (int (.power | default 1)) -}}
{{- $carry := int64 0 -}}
{{- $product := "" -}}
{{- range reverse (splitList "" $digits) -}}
{{- $value := add (mul (int64 .) $factor) $carry -}}
{{- $product = printf "%d%s" (mod $value 10) $product -}}
{{- $carry = div $value 10 -}}
{{- end -}}
{{- if gt $carry 0 -}}{{- $product = printf "%d%s" $carry $product -}}{{- end -}}
{{- $digits = regexReplaceAll "^0+" $product "" | default "0" -}}
{{- end -}}
{{- if gt $scale 0 -}}
{{- $cut := max 0 (sub (len $digits) $scale) | int -}}
{{- if and .exact (regexMatch "[1-9]" (substr $cut (len $digits) $digits)) -}}{{- fail .error -}}{{- end -}}
{{- $digits = substr 0 $cut $digits | default "0" -}}
{{- else if lt $scale 0 -}}
{{- if gt (add (len $digits) (mul -1 $scale)) 19 -}}{{- fail .error -}}{{- end -}}
{{- $digits = printf "%s%s" $digits (repeat (int (mul -1 $scale)) "0") -}}
{{- end -}}
{{- $digits = regexReplaceAll "^0+" $digits "" | default "0" -}}
{{- $limit := .limit | default "9223372036854775807" -}}
{{- if or (gt (len $digits) (len $limit)) (and (eq (len $digits) (len $limit)) (gt $digits $limit)) -}}{{- fail .error -}}{{- end -}}
{{- $digits -}}
{{- end -}}

{{/* Managed mode requires an explicit positive size. Go startup validation
     remains authoritative; reject invalid chart inputs before deployment. */}}
{{- define "snapshot.nodeCacheManaged" -}}
{{- $cache := .Values.storage.nodeCache | default dict -}}
{{- if and $cache.enabled (hasKey $cache "maxSize") (ne $cache.maxSize nil) -}}
{{- $size := $cache.maxSize | toString -}}
{{- $sizeError := "storage.nodeCache.maxSize must be positive whole bytes within int64" -}}
{{- $number := regexFind "^[0-9]+(\\.[0-9]+)?" $size -}}
{{- $suffix := trimPrefix $number $size -}}
{{- if eq $number "" -}}{{- fail $sizeError -}}{{- end -}}
{{- $args := dict "number" $number "exact" true "error" $sizeError -}}
{{- if regexMatch "^[eE][+-]?[0-9]+$" $suffix -}}
{{- $exponent := trimPrefix "e" (lower $suffix) -}}
{{- $magnitude := regexReplaceAll "^[+-]?0*" $exponent "" | default "0" -}}
{{- $bound := toString (add (len $number) 19) -}}
{{- if or (gt (len $magnitude) (len $bound)) (and (eq (len $magnitude) (len $bound)) (gt $magnitude $bound)) -}}{{- fail $sizeError -}}{{- end -}}
{{- $signed := int64 $magnitude -}}
{{- if hasPrefix "-" $exponent -}}{{- $signed = mul -1 $signed -}}{{- end -}}
{{- $_ := set $args "exponent" $signed -}}
{{- else if has $suffix (list "Ki" "Mi" "Gi" "Ti" "Pi" "Ei") -}}
{{- $_ := set $args "factor" (include "snapshot.quantityBytes" "1Ki" | int64) -}}
{{- range $index, $unit := list "Ki" "Mi" "Gi" "Ti" "Pi" "Ei" -}}
{{- if eq $suffix $unit -}}{{- $_ := set $args "power" (add1 $index) -}}{{- end -}}
{{- end -}}
{{- else if has $suffix (list "k" "M" "G" "T" "P" "E") -}}
{{- range $index, $unit := list "k" "M" "G" "T" "P" "E" -}}
{{- if eq $suffix $unit -}}{{- $_ := set $args "exponent" (mul 3 (add1 $index)) -}}{{- end -}}
{{- end -}}
{{- else if ne $suffix "" -}}{{- fail $sizeError -}}
{{- end -}}
{{- $bytes := include "snapshot.nodeCacheScaledNumber" $args -}}
{{- if or (eq $bytes "0") (and (hasKey $args "factor") (eq $bytes "9223372036854775807")) -}}{{- fail $sizeError -}}{{- end -}}
{{- $timeout := "2h" -}}
{{- if hasKey $cache "fillTimeout" -}}{{- $timeout = $cache.fillTimeout -}}{{- end -}}
{{- $timeError := "storage.nodeCache.fillTimeout must be a positive duration within uint32 seconds" -}}
{{- if not (regexMatch "^([0-9]+(\\.[0-9]+)?(ns|us|µs|ms|s|m|h))+$" $timeout) -}}{{- fail $timeError -}}{{- end -}}
{{- $total := int64 0 -}}
{{- $maximum := int64 4294967295000000000 -}}
{{- $units := dict "ns" 1 "us" 1000 "µs" 1000 "ms" 1000000 "s" 1000000000 "m" 60000000000 "h" 3600000000000 -}}
{{- range regexFindAll "[0-9]+(\\.[0-9]+)?(ns|us|µs|ms|s|m|h)" $timeout -1 -}}
{{- $unit := regexFind "[a-zµ]+$" . -}}
{{- $number := trimSuffix $unit . -}}
{{- $value := include "snapshot.nodeCacheScaledNumber" (dict "number" $number "factor" (get $units $unit) "limit" (toString $maximum) "error" $timeError) | int64 -}}
{{- if gt $value (sub $maximum $total) -}}{{- fail $timeError -}}{{- end -}}
{{- $total = add $total $value -}}
{{- end -}}
{{- if eq $total (int64 0) -}}{{- fail $timeError -}}{{- end -}}
{{- if and (hasKey $cache "maxStoreFills") (le (int64 $cache.maxStoreFills) 0) -}}
{{- fail "storage.nodeCache.maxStoreFills must be a positive integer" -}}
{{- end -}}
true
{{- end -}}
{{- end -}}
