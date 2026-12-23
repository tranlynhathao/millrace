{{- define "millrace.labels" -}}
app.kubernetes.io/name: millrace
app.kubernetes.io/instance: {{ .root.Release.Name }}
app.kubernetes.io/component: {{ .component }}
{{- end }}

{{- define "millrace.image" -}}
{{ required "Set api.image.repository and workers.<class>.image.repository: no images are published." .image.repository }}:{{ .image.tag | default .root.Chart.AppVersion }}
{{- end }}

{{/* Settings both programs read. Secrets come from the Secret, everything else from here. */}}
{{- define "millrace.env" -}}
- { name: NATS_URL, value: {{ .Values.config.natsUrl | quote }} }
- { name: NATS_REPLICAS, value: {{ .Values.config.natsReplicas | quote }} }
- { name: LEASE, value: {{ .Values.config.lease | quote }} }
- { name: OTEL_EXPORTER_OTLP_ENDPOINT, value: {{ .Values.config.tracesTo | quote }} }
- { name: S3_ENDPOINT, value: {{ .Values.config.s3.endpoint | quote }} }
- { name: S3_PUBLIC_ENDPOINT, value: {{ .Values.config.s3.publicEndpoint | quote }} }
- { name: S3_REGION, value: {{ .Values.config.s3.region | quote }} }
- { name: S3_BUCKET, value: {{ .Values.config.s3.bucket | quote }} }
- { name: S3_SECURE, value: {{ .Values.config.s3.secure | quote }} }
{{- end }}

{{- define "millrace.locked" -}}
allowPrivilegeEscalation: false
readOnlyRootFilesystem: true
capabilities: { drop: [ALL] }
{{- end }}
