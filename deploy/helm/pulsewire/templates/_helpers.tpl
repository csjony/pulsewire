{{- define "pulsewire.fullname" -}}
{{- if contains .Chart.Name .Release.Name -}}
{{- .Release.Name | trunc 63 | trimSuffix "-" -}}
{{- else -}}
{{- printf "%s-%s" .Release.Name .Chart.Name | trunc 63 | trimSuffix "-" -}}
{{- end -}}
{{- end -}}

{{- define "pulsewire.labels" -}}
app.kubernetes.io/name: {{ .Chart.Name }}
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
helm.sh/chart: {{ printf "%s-%s" .Chart.Name .Chart.Version }}
{{- end -}}

{{- define "pulsewire.selector" -}}
app.kubernetes.io/name: {{ .root.Chart.Name }}
app.kubernetes.io/instance: {{ .root.Release.Name }}
app.kubernetes.io/component: {{ .component }}
{{- end -}}

{{- define "pulsewire.image" -}}
{{ .Values.image.repository }}:{{ .Values.image.tag | default .Chart.AppVersion }}
{{- end -}}

{{/* Shared pod spec. Call with (dict "root" $ "component" "ingest" "values" .Values.ingest "args" ...) */}}
{{- define "pulsewire.deployment" -}}
{{- $root := .root -}}
apiVersion: apps/v1
kind: Deployment
metadata:
  name: {{ include "pulsewire.fullname" $root }}-{{ .component }}
  labels:
    {{- include "pulsewire.labels" $root | nindent 4 }}
    app.kubernetes.io/component: {{ .component }}
spec:
  {{- if not (and (eq .component "ingest") $root.Values.ingest.autoscaling.enabled) }}
  replicas: {{ .values.replicas }}
  {{- end }}
  revisionHistoryLimit: 5
  selector:
    matchLabels:
      {{- include "pulsewire.selector" . | nindent 6 }}
  template:
    metadata:
      labels:
        {{- include "pulsewire.selector" . | nindent 8 }}
      annotations:
        checksum/config: {{ include (print $root.Template.BasePath "/configmap.yaml") $root | sha256sum }}
    spec:
      automountServiceAccountToken: false  # no service talks to the Kubernetes API
      {{- with $root.Values.imagePullSecrets }}
      imagePullSecrets:
        {{- toYaml . | nindent 8 }}
      {{- end }}
      securityContext:
        {{- toYaml $root.Values.podSecurityContext | nindent 8 }}
      terminationGracePeriodSeconds: 30
      containers:
        - name: {{ .component }}
          image: {{ include "pulsewire.image" $root }}
          imagePullPolicy: {{ $root.Values.image.pullPolicy }}
          command: ["/{{ .component }}"]
          envFrom:
            - configMapRef:
                name: {{ include "pulsewire.fullname" $root }}
          env:
            - name: PULSEWIRE_CLICKHOUSE_PASSWORD
              valueFrom:
                secretKeyRef:
                  name: {{ $root.Values.clickhouse.passwordSecret }}
                  key: password
                  optional: {{ eq .component "ingest" }}
            {{- if ne .component "sink" }}
            - name: PULSEWIRE_API_KEYS
              valueFrom:
                secretKeyRef:
                  name: {{ $root.Values.apiKeysSecret }}
                  key: api-keys
            {{- end }}
          ports:
            {{- if .port }}
            - name: {{ .portName }}
              containerPort: {{ .port }}
            {{- end }}
            - name: ops
              containerPort: 9090
          {{- if eq .component "ingest" }}
          livenessProbe:
            grpc:
              port: {{ .port }}
            periodSeconds: 10
          {{- else }}
          livenessProbe:
            httpGet: { path: /healthz, port: ops }
            periodSeconds: 10
          {{- end }}
          readinessProbe:
            httpGet: { path: /readyz, port: ops }
            periodSeconds: 5
            failureThreshold: 3
          resources:
            {{- toYaml .values.resources | nindent 12 }}
          securityContext:
            {{- toYaml $root.Values.containerSecurityContext | nindent 12 }}
      {{- with $root.Values.nodeSelector }}
      nodeSelector:
        {{- toYaml . | nindent 8 }}
      {{- end }}
      {{- with $root.Values.tolerations }}
      tolerations:
        {{- toYaml . | nindent 8 }}
      {{- end }}
      {{- with $root.Values.affinity }}
      affinity:
        {{- toYaml . | nindent 8 }}
      {{- end }}
{{- end -}}
