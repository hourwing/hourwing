{{/* Chart name. */}}
{{- define "hourwing.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 40 | trimSuffix "-" }}
{{- end }}

{{/* Release full name, short enough for "<fullname>-storage-<ordinal>" to be a DNS label. */}}
{{- define "hourwing.fullname" -}}
{{- if .Values.fullnameOverride }}
{{- .Values.fullnameOverride | trunc 40 | trimSuffix "-" }}
{{- else }}
{{- $name := default .Chart.Name .Values.nameOverride }}
{{- if contains $name .Release.Name }}
{{- .Release.Name | trunc 40 | trimSuffix "-" }}
{{- else }}
{{- printf "%s-%s" .Release.Name $name | trunc 40 | trimSuffix "-" }}
{{- end }}
{{- end }}
{{- end }}

{{- define "hourwing.labels" -}}
helm.sh/chart: {{ printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" }}
{{ include "hourwing.selectorLabels" . }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end }}

{{- define "hourwing.selectorLabels" -}}
app.kubernetes.io/name: {{ include "hourwing.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end }}

{{- define "hourwing.serviceAccountName" -}}
{{- if .Values.serviceAccount.create }}
{{- default (include "hourwing.fullname" .) .Values.serviceAccount.name }}
{{- else }}
{{- default "default" .Values.serviceAccount.name }}
{{- end }}
{{- end }}

{{- define "hourwing.image" -}}
{{- printf "%s:%s" .Values.image.repository (default .Chart.AppVersion .Values.image.tag) }}
{{- end }}

{{- define "hourwing.peersService" -}}
{{- printf "%s-peers" (include "hourwing.fullname" .) }}
{{- end }}

{{/* The ConfigMap with the peer certificate revocation list. */}}
{{- define "hourwing.crlConfigMap" -}}
{{- default (printf "%s-crl" .Values.peerTLS.existingSecret) .Values.peerTLS.crlConfigMap }}
{{- end }}

{{/* Peer address of storage node N (1-based): the stable DNS name of StatefulSet pod N-1. */}}
{{- define "hourwing.peerAddress" -}}
{{- $root := index . 0 }}
{{- $node := index . 1 | int }}
{{- printf "%s-storage-%d.%s.%s.svc.%s:%d" (include "hourwing.fullname" $root) (sub $node 1) (include "hourwing.peersService" $root) $root.Release.Namespace $root.Values.clusterDomain ($root.Values.storage.peerPort | int) }}
{{- end }}

{{/* Rejects values that would not start, or that would change what the disks record. */}}
{{- define "hourwing.validate" -}}
{{- $genesis := .Values.cluster.genesisNodes | int }}
{{- $replicas := .Values.storage.replicas | int }}
{{- $tablets := .Values.cluster.tablets | int }}
{{- if not .Values.peerTLS.existingSecret }}
{{- fail "peerTLS.existingSecret is required: create it with deploy/helm/create-peer-tls-secret.sh" }}
{{- end }}
{{- if eq (empty .Values.auth.existingSecret) (not .Values.auth.allowAnonymous) }}
{{- fail "set exactly one of auth.existingSecret (bearer tokens) and auth.allowAnonymous=true" }}
{{- end }}
{{- if or (lt $genesis 3) (gt $genesis 6) }}
{{- fail "cluster.genesisNodes must be in 3..6" }}
{{- end }}
{{- if or (lt $replicas $genesis) (gt $replicas 6) }}
{{- fail "storage.replicas must be in cluster.genesisNodes..6: storage nodes cannot leave a cluster" }}
{{- end }}
{{- if not (has $tablets (list 2 4 8 16 32 64 128 256 512 1024 2048 4096)) }}
{{- fail "cluster.tablets must be a power of two in 2..4096" }}
{{- end }}
{{- if and (gt $replicas 3) (lt $tablets $replicas) }}
{{- fail "cluster.tablets must be at least storage.replicas" }}
{{- end }}
{{- range $key := list "cluster" "tablets" "peers" "join_peers" "require_route_key" "auth_tokens_file" }}
{{- if hasKey $.Values.cluster.extraConfig $key }}
{{- fail (printf "cluster.extraConfig cannot set %s; the chart derives it" $key) }}
{{- end }}
{{- end }}
{{- $sts := lookup "apps/v1" "StatefulSet" .Release.Namespace (printf "%s-storage" (include "hourwing.fullname" .)) }}
{{- if and $sts (lt $replicas (int $sts.spec.replicas)) }}
{{- fail (printf "storage.replicas cannot go below the running %d: storage nodes cannot leave a cluster" (int $sts.spec.replicas)) }}
{{- end }}
{{- $cm := lookup "v1" "ConfigMap" .Release.Namespace (include "hourwing.fullname" .) }}
{{- if and $cm $cm.data (index $cm.data "cluster.json") }}
{{- $old := index $cm.data "cluster.json" | fromJson }}
{{- $new := include "hourwing.manifest" . | fromJson }}
{{- range $key := list "cluster" "tablets" "peers" }}
{{- if ne (toJson (index $old $key)) (toJson (index $new $key)) }}
{{- fail (printf "%s is recorded on every disk and cannot change (was %s, now %s)" $key (toJson (index $old $key)) (toJson (index $new $key))) }}
{{- end }}
{{- end }}
{{- end }}
{{- end }}

{{/* cluster.json without join_peers; a change restarts the pods. */}}
{{- define "hourwing.baseManifest" -}}
{{- $manifest := deepCopy .Values.cluster.extraConfig }}
{{- $_ := set $manifest "cluster" (default (include "hourwing.fullname" .) .Values.cluster.name) }}
{{- $_ := set $manifest "tablets" (.Values.cluster.tablets | int) }}
{{- $peers := dict }}
{{- range $node := untilStep 1 (add (.Values.cluster.genesisNodes | int) 1 | int) 1 }}
{{- $_ := set $peers (toString $node) (include "hourwing.peerAddress" (list $ $node)) }}
{{- end }}
{{- $_ := set $manifest "peers" $peers }}
{{- if .Values.cluster.retentionPeriod }}
{{- $_ := set $manifest "retention_period" .Values.cluster.retentionPeriod }}
{{- end }}
{{- if .Values.cluster.selfMonitoring }}
{{- $_ := set $manifest "self_monitoring" true }}
{{- end }}
{{- if .Values.auth.existingSecret }}
{{- $_ := set $manifest "require_route_key" true }}
{{- $_ := set $manifest "auth_tokens_file" (printf "/etc/hourwing/auth/%s" .Values.auth.key) }}
{{- end }}
{{- toJson $manifest }}
{{- end }}

{{/* cluster.json: genesis peers, then nodes added by raising storage.replicas. */}}
{{- define "hourwing.manifest" -}}
{{- $manifest := include "hourwing.baseManifest" . | fromJson }}
{{- $joins := dict }}
{{- range $node := untilStep (add (.Values.cluster.genesisNodes | int) 1 | int) (add (.Values.storage.replicas | int) 1 | int) 1 }}
{{- $_ := set $joins (toString $node) (include "hourwing.peerAddress" (list $ $node)) }}
{{- end }}
{{- if $joins }}
{{- $_ := set $manifest "join_peers" $joins }}
{{- end }}
{{- toPrettyJson $manifest }}
{{- end }}

{{/* Copies one identity from the peer TLS Secret into the in-memory TLS directory. */}}
{{- define "hourwing.tlsInit" -}}
- name: peer-tls
  image: {{ include "hourwing.image" .root }}
  imagePullPolicy: {{ .root.Values.image.pullPolicy }}
  command:
    - /bin/sh
    - -ec
    - |
      {{- if eq .identity "node" }}
      identity="node-$(( ${HOSTNAME##*-} + 1 ))"
      {{- else }}
      identity=gateway
      {{- end }}
      cp /peer-tls-secret/ca.pem /etc/hourwing/tls/ca.pem
      cp "/peer-tls-secret/$identity.cert.pem" /etc/hourwing/tls/cert.pem
      cp "/peer-tls-secret/$identity.key.pem" /etc/hourwing/tls/key.pem
      chmod 0600 /etc/hourwing/tls/key.pem
      # The revocation list stays in its ConfigMap volume, which the kubelet keeps current.
      ln -s /etc/hourwing/crl/crl.pem /etc/hourwing/tls/crl.pem
  securityContext:
    {{- toYaml .root.Values.securityContext | nindent 4 }}
  volumeMounts:
    - name: peer-tls-secret
      mountPath: /peer-tls-secret
      readOnly: true
    - name: peer-tls
      mountPath: /etc/hourwing/tls
{{- end }}
