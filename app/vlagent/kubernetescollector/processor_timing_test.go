package kubernetescollector

import (
	"testing"

	"github.com/VictoriaMetrics/VictoriaLogs/app/vlinsert/insertutil"
)

func BenchmarkProcessorFullLines(b *testing.B) {
	data := []string{
		"2025-10-16T15:37:36.330062387Z stderr F foo",
		"2025-10-16T15:37:36.330062387Z stderr F bar",
		"2025-10-16T15:37:36.330062387Z stderr F buz",
	}
	benchmarkProcessor(b, data)
}

func BenchmarkProcessorPartialLines(b *testing.B) {
	in := []string{
		"2025-10-16T15:37:36.330062387Z stderr P foo",
		"2025-10-16T15:37:36.330062387Z stderr P bar",
		"2025-10-16T15:37:36.330062387Z stderr F buz",
	}
	benchmarkProcessor(b, in)
}

func BenchmarkProcessorKlog(b *testing.B) {
	in := []string{
		`2025-12-15T10:34:25.637326000Z stderr F I1215 10:34:25.637326       1 serving.go:374] Generated self-signed cert (/tmp/apiserver.crt, /tmp/apiserver.key)`,
		`2025-12-15T10:34:25.872911000Z stderr F I1215 10:34:25.872911       1 handler.go:275] Adding GroupVersion metrics.k8s.io v1beta1 to ResourceManager`,
		`2025-12-15T10:34:25.977313000Z stderr F I1215 10:34:25.977313       1 requestheader_controller.go:169] Starting RequestHeaderAuthRequestController`,
		`2025-12-15T10:34:25.977317000Z stderr F I1215 10:34:25.977317       1 configmap_cafile_content.go:202] "Starting controller" name="client-ca::kube-system::extension-apiserver-authentication::client-ca-file"`,
		`2025-12-15T10:34:25.977332000Z stderr F I1215 10:34:25.977332       1 shared_informer.go:311] Waiting for caches to sync for RequestHeaderAuthRequestController`,
		`2025-12-15T10:34:25.977336000Z stderr F I1215 10:34:25.977336       1 shared_informer.go:311] Waiting for caches to sync for client-ca::kube-system::extension-apiserver-authentication::requestheader-client-ca-file`,
		`2025-12-15T10:34:25.977526000Z stderr F I1215 10:34:25.977526       1 dynamic_serving_content.go:132] "Starting controller" name="serving-cert::/tmp/apiserver.crt::/tmp/apiserver.key"`,
		`2025-12-15T10:34:25.977591000Z stderr F I1215 10:34:25.977591       1 secure_serving.go:213] Serving securely on [::]:10250`,
		`2025-12-15T10:34:25.977605000Z stderr F I1215 10:34:25.977605       1 tlsconfig.go:240] "Starting DynamicServingCertificateController"`,
		`2025-12-15T10:34:26.077533000Z stderr F I1215 10:34:26.077533       1 shared_informer.go:318] Caches are synced for RequestHeaderAuthRequestController`,
		`2025-12-15T10:34:26.948143000Z stderr F I1215 10:34:26.948143       1 server.go:191] "Failed probe" probe="metric-storage-ready" err="no metrics to serve"`,
	}
	benchmarkProcessor(b, in)
}

func BenchmarkProcessorJSON(b *testing.B) {
	in := []string{
		`2025-12-15T10:34:25.637326000Z stderr F {"message":"Generated self-signed cert","file":"/tmp/apiserver.crt","key":"/tmp/apiserver.key","severity":"INFO","kubernetes.container_name":"test-container","kubernetes.pod_name":"test-pod","kubernetes.pod_namespace":"test-namespace"}`,
		`2025-12-15T10:34:25.872911000Z stderr F {"message":"Adding GroupVersion metrics.k8s.io v1beta1 to ResourceManager","component":"handler","severity":"INFO","kubernetes.container_name":"test-container","kubernetes.pod_name":"test-pod","kubernetes.pod_namespace":"test-namespace"}`,
		`2025-12-15T10:34:25.977313000Z stderr F {"message":"Starting RequestHeaderAuthRequestController","controller":"requestheader","severity":"INFO","kubernetes.container_name":"test-container","kubernetes.pod_name":"test-pod","kubernetes.pod_namespace":"test-namespace"}`,
		`2025-12-15T10:34:25.977317000Z stderr F {"message":"Starting controller","name":"client-ca::kube-system::extension-apiserver-authentication::client-ca-file","severity":"INFO","kubernetes.container_name":"test-container","kubernetes.pod_name":"test-pod","kubernetes.pod_namespace":"test-namespace"}`,
		`2025-12-15T10:34:25.977332000Z stderr F {"message":"Waiting for caches to sync for RequestHeaderAuthRequestController","controller":"shared_informer","severity":"INFO","kubernetes.container_name":"test-container","kubernetes.pod_name":"test-pod","kubernetes.pod_namespace":"test-namespace"}`,
		`2025-12-15T10:34:25.977336000Z stderr F {"message":"Waiting for caches to sync","controller":"client-ca::kube-system::extension-apiserver-authentication::requestheader-client-ca-file","severity":"INFO","kubernetes.container_name":"test-container","kubernetes.pod_name":"test-pod","kubernetes.pod_namespace":"test-namespace"}`,
		`2025-12-15T10:34:25.977526000Z stderr F {"message":"Starting controller","name":"serving-cert::/tmp/apiserver.crt::/tmp/apiserver.key","component":"dynamic_serving","severity":"INFO","kubernetes.container_name":"test-container","kubernetes.pod_name":"test-pod","kubernetes.pod_namespace":"test-namespace"}`,
		`2025-12-15T10:34:25.977591000Z stderr F {"message":"Serving securely on [::]:10250","component":"secure_serving","severity":"INFO","kubernetes.container_name":"test-container","kubernetes.pod_name":"test-pod","kubernetes.pod_namespace":"test-namespace"}`,
		`2025-12-15T10:34:25.977605000Z stderr F {"message":"Starting DynamicServingCertificateController","component":"tlsconfig","severity":"INFO","kubernetes.container_name":"test-container","kubernetes.pod_name":"test-pod","kubernetes.pod_namespace":"test-namespace"}`,
		`2025-12-15T10:34:26.077533000Z stderr F {"message":"Caches are synced for RequestHeaderAuthRequestController","controller":"shared_informer","severity":"INFO","kubernetes.container_name":"test-container","kubernetes.pod_name":"test-pod","kubernetes.pod_namespace":"test-namespace"}`,
		`2025-12-15T10:34:26.948143000Z stderr F {"message":"Failed probe","probe":"metric-storage-ready","error":"no metrics to serve","severity":"ERROR","kubernetes.container_name":"test-container","kubernetes.pod_name":"test-pod","kubernetes.pod_namespace":"test-namespace"}`,
	}
	benchmarkProcessor(b, in)
}

func benchmarkProcessor(b *testing.B, logLines []string) {
	totalSize := 0

	var rawLines [][]byte
	for _, s := range logLines {
		totalSize += len(s)
		rawLines = append(rawLines, []byte(s))
	}
	b.SetBytes(int64(totalSize))
	b.ReportAllocs()

	n := node{
		Metadata: objectMeta{
			Name:            "ip-10-0-42-17.eu-west-1.compute.internal",
			ResourceVersion: "184729301",
			Labels: map[string]string{
				"beta.kubernetes.io/arch":                  "amd64",
				"beta.kubernetes.io/instance-type":         "m6i.2xlarge",
				"beta.kubernetes.io/os":                    "linux",
				"eks.amazonaws.com/capacityType":           "ON_DEMAND",
				"eks.amazonaws.com/nodegroup":              "general-purpose-v3",
				"eks.amazonaws.com/nodegroup-image":        "ami-0a1b2c3d4e5f67890",
				"failure-domain.beta.kubernetes.io/region": "eu-west-1",
				"failure-domain.beta.kubernetes.io/zone":   "eu-west-1b",
				"karpenter.sh/capacity-type":               "on-demand",
				"kubernetes.io/arch":                       "amd64",
				"kubernetes.io/hostname":                   "ip-10-0-42-17.eu-west-1.compute.internal",
				"kubernetes.io/os":                         "linux",
				"node.kubernetes.io/instance-type":         "m6i.2xlarge",
				"topology.ebs.csi.aws.com/zone":            "eu-west-1b",
				"topology.kubernetes.io/region":            "eu-west-1",
				"topology.kubernetes.io/zone":              "eu-west-1b",
				"team":                                     "platform",
			},
			Annotations: map[string]string{
				"alpha.kubernetes.io/provided-node-ip":                   "10.0.42.17",
				"csi.volume.kubernetes.io/nodeid":                        `{"ebs.csi.aws.com":"i-0f1e2d3c4b5a69788"}`,
				"node.alpha.kubernetes.io/ttl":                           "0",
				"volumes.kubernetes.io/controller-managed-attach-detach": "true",
			},
		},
	}

	ns := namespace{
		Metadata: objectMeta{
			Name:            "payments",
			ResourceVersion: "99120344",
			Labels: map[string]string{
				"kubernetes.io/metadata.name":        "payments",
				"istio-injection":                    "enabled",
				"pod-security.kubernetes.io/enforce": "baseline",
				"team":                               "payments",
				"env":                                "production",
			},
			Annotations: map[string]string{
				"scheduler.alpha.kubernetes.io/node-selector": "team=platform",
				"argocd.argoproj.io/sync-wave":                "-1",
			},
		},
	}

	p := pod{
		Metadata: objectMeta{
			Name:            "checkout-api-7d9f8b6c5d-x2kqp",
			Namespace:       "payments",
			ResourceVersion: "184731877",
			Labels: map[string]string{
				"app":                                 "checkout-api",
				"app.kubernetes.io/name":              "checkout-api",
				"app.kubernetes.io/instance":          "checkout-api-prod",
				"app.kubernetes.io/version":           "2.14.3",
				"app.kubernetes.io/component":         "backend",
				"app.kubernetes.io/part-of":           "payments-platform",
				"app.kubernetes.io/managed-by":        "Helm",
				"helm.sh/chart":                       "checkout-api-1.8.0",
				"pod-template-hash":                   "7d9f8b6c5d",
				"security.istio.io/tlsMode":           "istio",
				"service.istio.io/canonical-name":     "checkout-api",
				"service.istio.io/canonical-revision": "2.14.3",
			},
			Annotations: map[string]string{
				"kubectl.kubernetes.io/restartedAt":              "2026-12-18T09:41:07Z",
				"kubectl.kubernetes.io/default-container":        "checkout-api",
				"checksum/config":                                "3f2a9c1e8b7d6f5a4e3d2c1b0a9f8e7d6c5b4a3f2e1d0c9b8a7f6e5d4c3b2a1f",
				"prometheus.io/scrape":                           "true",
				"prometheus.io/port":                             "9102",
				"prometheus.io/path":                             "/metrics",
				"sidecar.istio.io/status":                        `{"initContainers":["istio-init"],"containers":["istio-proxy"],"volumes":["istio-envoy","istio-data","istio-podinfo","istio-token","istiod-ca-cert"],"imagePullSecrets":null,"revision":"default"}`,
				"kubernetes.io/psp":                              "eks.privileged",
				"cluster-autoscaler.kubernetes.io/safe-to-evict": "true",
			},
		},
		Spec: podSpec{
			NodeName: "ip-10-0-42-17.eu-west-1.compute.internal",
			Containers: []podContainer{
				{Name: "checkout-api"},
				{Name: "istio-proxy"},
			},
			InitContainers: []podContainer{
				{Name: "istio-init"},
			},
		},
		Status: podStatus{
			PodIP: "10.0.43.201",
			ContainerStatuses: []containerStatus{
				{Name: "checkout-api", ContainerID: "containerd://9b1f0c2e7a4d5f86c3b2a1e0d9f8c7b6a5e4d3c2b1a0f9e8d7c6b5a4f3e2d1c0"},
				{Name: "istio-proxy", ContainerID: "containerd://1a2b3c4d5e6f708192a3b4c5d6e7f8091a2b3c4d5e6f708192a3b4c5d6e7f809"},
			},
			InitContainerStatuses: []containerStatus{
				{Name: "istio-init", ContainerID: "containerd://f0e1d2c3b4a5968778695a4b3c2d1e0ff0e1d2c3b4a5968778695a4b3c2d1e0f"},
			},
		},
	}

	cs, _ := p.Status.findContainerStatus("checkout-api")
	metadataFields := getMetadataFields(n, ns, p, cs)

	storage := insertutil.BenchmarkStorage{}

	b.RunParallel(func(pb *testing.PB) {
		proc := newLogFileProcessor(storage, metadataFields)
		for pb.Next() {
			for _, line := range rawLines {
				proc.TryAddLine(line)
			}
		}
		proc.MustClose()
	})
}
