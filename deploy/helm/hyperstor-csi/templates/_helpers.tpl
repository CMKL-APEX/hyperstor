{{- define "csi.image" -}}
{{ .Values.image.repository }}:{{ .Values.image.tag | default .Chart.AppVersion }}
{{- end }}

{{- define "csi.nodeNamespace" -}}
{{ .Values.nodeIdentities.namespace | default (printf "%s-nodes" .Release.Namespace) }}
{{- end }}

{{- define "csi.labels" -}}
app.kubernetes.io/name: hyperstor-csi
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
helm.sh/chart: {{ .Chart.Name }}-{{ .Chart.Version | replace "+" "_" }}
{{- end }}

{{- define "csi.selector" -}}
app.kubernetes.io/name: hyperstor-csi
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end }}

{{- define "csi.api" -}}
{{- if not .Values.cluster.api }}{{ fail "cluster.api is needed: HOST:PORT of each map service member's cluster API" }}{{ end -}}
{{ join "," .Values.cluster.api }}
{{- end }}

{{- define "csi.meta" -}}
{{- if not .Values.cluster.meta }}{{ fail "cluster.meta is needed: HOST:PORT of each map service member" }}{{ end -}}
{{ join "," .Values.cluster.meta }}
{{- end }}
