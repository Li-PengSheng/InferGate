package k8sdiscovery

import (
	"testing"

	"github.com/Li-PengSheng/InferGate/internal/workerregistry"
	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

const (
	testNamespace = "ns"
	testService   = "svc"
	testPortName  = "grpc"
	testCapacity  = 4
	testPort      = int32(50051)
)

func boolPtr(v bool) *bool { return &v }

func strPtr(v string) *string { return &v }

func int32Ptr(v int32) *int32 { return &v }

func protocolPtr(v corev1.Protocol) *corev1.Protocol { return &v }

func testEndpoint(uid, addr string) discoveryv1.Endpoint {
	return discoveryv1.Endpoint{
		Addresses:  []string{addr},
		Conditions: discoveryv1.EndpointConditions{Ready: boolPtr(true)},
		TargetRef: &corev1.ObjectReference{
			Kind:      "Pod",
			Namespace: testNamespace,
			UID:       types.UID(uid),
		},
	}
}

func testSlice(name, namespace, service string, endpoints ...discoveryv1.Endpoint) *discoveryv1.EndpointSlice {
	return &discoveryv1.EndpointSlice{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: namespace,
			Labels:    map[string]string{discoveryv1.LabelServiceName: service},
		},
		AddressType: discoveryv1.AddressTypeIPv4,
		Ports: []discoveryv1.EndpointPort{{
			Name:     strPtr(testPortName),
			Port:     int32Ptr(testPort),
			Protocol: protocolPtr(corev1.ProtocolTCP),
		}},
		Endpoints: endpoints,
	}
}

func TestCollectInstancesAggregatesByPodUID(t *testing.T) {
	// 多切片合并、重复端点去重、按 UID 确定性排序；命名端口必须选取第二个端口而不是 Ports[0]。
	sliceWithHTTPFirst := testSlice("slice-a", testNamespace, testService,
		testEndpoint("uid-b", "10.0.0.2"),
		testEndpoint("uid-a", "10.0.0.1"),
		testEndpoint("uid-a", "10.0.0.1"), // 同一 UID 同一地址：去重
	)
	sliceWithHTTPFirst.Ports = []discoveryv1.EndpointPort{
		{Name: strPtr("http"), Port: int32Ptr(8080), Protocol: protocolPtr(corev1.ProtocolTCP)},
		{Name: strPtr(testPortName), Port: int32Ptr(testPort), Protocol: protocolPtr(corev1.ProtocolTCP)},
	}
	duplicateAcrossSlice := testSlice("slice-b", testNamespace, testService, testEndpoint("uid-a", "10.0.0.1"))
	otherService := testSlice("slice-c", testNamespace, "other-service", testEndpoint("uid-other", "10.0.0.9"))
	otherNamespace := testSlice("slice-d", "other-ns", testService, testEndpoint("uid-ns", "10.0.0.8"))
	IPv6Slice := testSlice("slice-e", testNamespace, testService, testEndpoint("uid-ipv6", "10.0.0.7"))
	IPv6Slice.AddressType = discoveryv1.AddressTypeIPv6

	got, skipped := collectInstances(
		[]*discoveryv1.EndpointSlice{duplicateAcrossSlice, otherNamespace, sliceWithHTTPFirst, otherService, IPv6Slice},
		testNamespace, testService, testPortName, testCapacity,
	)
	want := []workerregistry.Instance{
		{ID: "uid-a", Addr: "10.0.0.1:50051", Capacity: testCapacity},
		{ID: "uid-b", Addr: "10.0.0.2:50051", Capacity: testCapacity},
	}
	if !sameInstances(got, want) {
		t.Fatalf("collectInstances() = %+v, want %+v", got, want)
	}
	if skipped == 0 {
		t.Fatal("collectInstances() skipped = 0, want skipped diagnostics for ignored slices")
	}
}

func TestCollectInstancesRejectsUnsafeEndpoints(t *testing.T) {
	tests := []struct {
		name   string
		mutate func(*discoveryv1.EndpointSlice)
	}{
		{
			name: "缺少 targetRef",
			mutate: func(s *discoveryv1.EndpointSlice) {
				s.Endpoints[0].TargetRef = nil
			},
		},
		{
			name: "缺少 Pod UID",
			mutate: func(s *discoveryv1.EndpointSlice) {
				s.Endpoints[0].TargetRef.UID = ""
			},
		},
		{
			name: "targetRef 非 Pod",
			mutate: func(s *discoveryv1.EndpointSlice) {
				s.Endpoints[0].TargetRef.Kind = "Service"
			},
		},
		{
			name: "targetRef 命名空间不匹配",
			mutate: func(s *discoveryv1.EndpointSlice) {
				s.Endpoints[0].TargetRef.Namespace = "other-ns"
			},
		},
		{
			name: "Ready 为 nil（保守视为未就绪）",
			mutate: func(s *discoveryv1.EndpointSlice) {
				s.Endpoints[0].Conditions.Ready = nil
			},
		},
		{
			name: "Ready 为 false",
			mutate: func(s *discoveryv1.EndpointSlice) {
				s.Endpoints[0].Conditions.Ready = boolPtr(false)
			},
		},
		{
			name: "Serving 显式为 false",
			mutate: func(s *discoveryv1.EndpointSlice) {
				s.Endpoints[0].Conditions.Serving = boolPtr(false)
			},
		},
		{
			name: "Terminating 为 true",
			mutate: func(s *discoveryv1.EndpointSlice) {
				s.Endpoints[0].Conditions.Terminating = boolPtr(true)
			},
		},
		{
			name: "端点含多个地址",
			mutate: func(s *discoveryv1.EndpointSlice) {
				s.Endpoints[0].Addresses = []string{"10.0.0.1", "10.0.0.2"}
			},
		},
		{
			name: "地址非法",
			mutate: func(s *discoveryv1.EndpointSlice) {
				s.Endpoints[0].Addresses = []string{"not-an-ip"}
			},
		},
		{
			name: "IPv4 类型中的 IPv4-mapped IPv6 地址",
			mutate: func(s *discoveryv1.EndpointSlice) {
				s.Endpoints[0].Addresses = []string{"::ffff:10.0.0.1"}
			},
		},
		{
			name: "AddressType 为 IPv6",
			mutate: func(s *discoveryv1.EndpointSlice) {
				s.AddressType = discoveryv1.AddressTypeIPv6
			},
		},
		{
			name: "AddressType 为 FQDN",
			mutate: func(s *discoveryv1.EndpointSlice) {
				s.AddressType = discoveryv1.AddressTypeFQDN
			},
		},
		{
			name: "缺少命名端口",
			mutate: func(s *discoveryv1.EndpointSlice) {
				s.Ports = []discoveryv1.EndpointPort{{Name: strPtr("http"), Port: int32Ptr(8080), Protocol: protocolPtr(corev1.ProtocolTCP)}}
			},
		},
		{
			name: "端口名称为 nil",
			mutate: func(s *discoveryv1.EndpointSlice) {
				s.Ports[0].Name = nil
			},
		},
		{
			name: "端口协议为 UDP",
			mutate: func(s *discoveryv1.EndpointSlice) {
				s.Ports[0].Protocol = protocolPtr(corev1.ProtocolUDP)
			},
		},
		{
			name: "端口值为 nil",
			mutate: func(s *discoveryv1.EndpointSlice) {
				s.Ports[0].Port = nil
			},
		},
		{
			name: "端口值为 0",
			mutate: func(s *discoveryv1.EndpointSlice) {
				s.Ports[0].Port = int32Ptr(0)
			},
		},
		{
			name: "端口值越界",
			mutate: func(s *discoveryv1.EndpointSlice) {
				s.Ports[0].Port = int32Ptr(70000)
			},
		},
		{
			name: "同名端口重复",
			mutate: func(s *discoveryv1.EndpointSlice) {
				s.Ports = append(s.Ports, discoveryv1.EndpointPort{Name: strPtr(testPortName), Port: int32Ptr(50052), Protocol: protocolPtr(corev1.ProtocolTCP)})
			},
		},
		{
			name: "Service 名称标签不匹配",
			mutate: func(s *discoveryv1.EndpointSlice) {
				s.Labels[discoveryv1.LabelServiceName] = "other-service"
			},
		},
		{
			name: "切片 namespace 不匹配",
			mutate: func(s *discoveryv1.EndpointSlice) {
				s.Namespace = "other-ns"
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			slice := testSlice("slice-a", testNamespace, testService, testEndpoint("uid-a", "10.0.0.1"))
			tc.mutate(slice)
			got, _ := collectInstances([]*discoveryv1.EndpointSlice{slice}, testNamespace, testService, testPortName, testCapacity)
			if len(got) != 0 {
				t.Fatalf("collectInstances() = %+v, want no instance", got)
			}
		})
	}

	// 对照：满足全部条件的端点必须被接收，避免上面的表全部因无关原因被跳过。
	got, _ := collectInstances(
		[]*discoveryv1.EndpointSlice{testSlice("slice-ok", testNamespace, testService, testEndpoint("uid-ok", "10.0.0.1"))},
		testNamespace, testService, testPortName, testCapacity,
	)
	if len(got) != 1 || got[0].ID != "uid-ok" || got[0].Addr != "10.0.0.1:50051" {
		t.Fatalf("collectInstances(valid) = %+v, want uid-ok at 10.0.0.1:50051", got)
	}
}

func TestCollectInstancesRejectsConflictingUIDAddresses(t *testing.T) {
	// 同一 Pod UID 在不同切片出现两个 IPv4 地址时，无法判断哪个是当前有效身份，保守跳过整个 UID。
	got, _ := collectInstances([]*discoveryv1.EndpointSlice{
		testSlice("slice-a", testNamespace, testService, testEndpoint("uid-conflict", "10.0.0.1")),
		testSlice("slice-b", testNamespace, testService, testEndpoint("uid-conflict", "10.0.0.2")),
		testSlice("slice-c", testNamespace, testService, testEndpoint("uid-ok", "10.0.0.3")),
	}, testNamespace, testService, testPortName, testCapacity)
	want := []workerregistry.Instance{{ID: "uid-ok", Addr: "10.0.0.3:50051", Capacity: testCapacity}}
	if !sameInstances(got, want) {
		t.Fatalf("collectInstances() = %+v, want only %+v", got, want)
	}

	// 同一 UID 在两个切片中端口号不同，同样视为冲突。
	otherPort := testSlice("slice-port", testNamespace, testService, testEndpoint("uid-port", "10.0.0.4"))
	otherPort.Ports[0].Port = int32Ptr(50052)
	got, _ = collectInstances([]*discoveryv1.EndpointSlice{
		testSlice("slice-port-a", testNamespace, testService, testEndpoint("uid-port", "10.0.0.4")),
		otherPort,
	}, testNamespace, testService, testPortName, testCapacity)
	if len(got) != 0 {
		t.Fatalf("collectInstances(conflicting ports) = %+v, want no instance", got)
	}
}

func TestCollectInstancesNonDispatchableUIDStateWinsRegardlessOfOrder(t *testing.T) {
	// 同一 Pod UID 在 ready 与 terminating/未就绪切片同时出现时，非可派发状态必须阻止派发，
	// 结果不能依赖切片遍历顺序；移除冲突切片后必须恢复。
	mutations := []struct {
		name   string
		mutate func(*discoveryv1.Endpoint)
	}{
		{"Terminating", func(ep *discoveryv1.Endpoint) { ep.Conditions.Terminating = boolPtr(true) }},
		{"Ready false", func(ep *discoveryv1.Endpoint) { ep.Conditions.Ready = boolPtr(false) }},
		{"Ready nil", func(ep *discoveryv1.Endpoint) { ep.Conditions.Ready = nil }},
		{"Serving false", func(ep *discoveryv1.Endpoint) { ep.Conditions.Serving = boolPtr(false) }},
	}
	for _, tc := range mutations {
		t.Run(tc.name, func(t *testing.T) {
			readySlice := testSlice("slice-ready", testNamespace, testService, testEndpoint("uid-a", "10.0.0.1"))
			badSlice := testSlice("slice-bad", testNamespace, testService, testEndpoint("uid-a", "10.0.0.1"))
			tc.mutate(&badSlice.Endpoints[0])
			for _, order := range [][]*discoveryv1.EndpointSlice{{readySlice, badSlice}, {badSlice, readySlice}} {
				got, _ := collectInstances(order, testNamespace, testService, testPortName, testCapacity)
				if len(got) != 0 {
					t.Fatalf("collectInstances(order) = %+v, want no instance", got)
				}
			}
			got, _ := collectInstances([]*discoveryv1.EndpointSlice{readySlice}, testNamespace, testService, testPortName, testCapacity)
			want := []workerregistry.Instance{{ID: "uid-a", Addr: "10.0.0.1:50051", Capacity: testCapacity}}
			if !sameInstances(got, want) {
				t.Fatalf("collectInstances(after conflict removed) = %+v, want %+v", got, want)
			}
		})
	}
}

func TestCollectInstancesMalformedEndpointOrPortBlocksSameUID(t *testing.T) {
	// 无法解析的地址/端口同属该 UID 的异常状态；不能因另一片 ready 切片而恢复派发。
	cases := []struct {
		name   string
		mutate func(*discoveryv1.EndpointSlice)
	}{
		{"切片缺少命名端口", func(s *discoveryv1.EndpointSlice) {
			s.Ports = []discoveryv1.EndpointPort{{Name: strPtr("http"), Port: int32Ptr(8080), Protocol: protocolPtr(corev1.ProtocolTCP)}}
		}},
		{"端点地址非法", func(s *discoveryv1.EndpointSlice) { s.Endpoints[0].Addresses = []string{"not-an-ip"} }},
		{"端点含多个地址", func(s *discoveryv1.EndpointSlice) { s.Endpoints[0].Addresses = []string{"10.0.0.1", "10.0.0.2"} }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			readySlice := testSlice("slice-ready", testNamespace, testService, testEndpoint("uid-a", "10.0.0.1"))
			badSlice := testSlice("slice-bad", testNamespace, testService, testEndpoint("uid-a", "10.0.0.1"))
			tc.mutate(badSlice)
			for _, order := range [][]*discoveryv1.EndpointSlice{{readySlice, badSlice}, {badSlice, readySlice}} {
				got, _ := collectInstances(order, testNamespace, testService, testPortName, testCapacity)
				if len(got) != 0 {
					t.Fatalf("collectInstances(order) = %+v, want no instance", got)
				}
			}
		})
	}
}

func TestCollectInstancesRejectsDuplicateAddressAcrossDifferentUIDs(t *testing.T) {
	// 两个可派发 UID 同时声明相同 IP:port 时，无法区分真实身份；两者都跳过，避免按实例重复核算容量。
	for _, order := range [][]*discoveryv1.EndpointSlice{
		{testSlice("slice-a", testNamespace, testService, testEndpoint("uid-a", "10.0.0.1")), testSlice("slice-b", testNamespace, testService, testEndpoint("uid-b", "10.0.0.1"))},
		{testSlice("slice-b", testNamespace, testService, testEndpoint("uid-b", "10.0.0.1")), testSlice("slice-a", testNamespace, testService, testEndpoint("uid-a", "10.0.0.1"))},
	} {
		got, _ := collectInstances(order, testNamespace, testService, testPortName, testCapacity)
		if len(got) != 0 {
			t.Fatalf("collectInstances(duplicate address) = %+v, want no instance", got)
		}
	}

	// 旧 UID 已 terminating 时其地址不参与冲突判断；新 UID 复用同一 IP:port 必须恢复接流。
	oldEndpoint := testEndpoint("uid-old", "10.0.0.1")
	oldEndpoint.Conditions.Terminating = boolPtr(true)
	for _, order := range [][]*discoveryv1.EndpointSlice{
		{testSlice("slice-old", testNamespace, testService, oldEndpoint), testSlice("slice-new", testNamespace, testService, testEndpoint("uid-new", "10.0.0.1"))},
		{testSlice("slice-new", testNamespace, testService, testEndpoint("uid-new", "10.0.0.1")), testSlice("slice-old", testNamespace, testService, oldEndpoint)},
	} {
		got, _ := collectInstances(order, testNamespace, testService, testPortName, testCapacity)
		want := []workerregistry.Instance{{ID: "uid-new", Addr: "10.0.0.1:50051", Capacity: testCapacity}}
		if !sameInstances(got, want) {
			t.Fatalf("collectInstances(reused address) = %+v, want %+v", got, want)
		}
	}
}

func TestCollectInstancesBlockedUIDIsolatedByServiceAndNamespace(t *testing.T) {
	otherService := testSlice("slice-other-service", testNamespace, "other-service", testEndpoint("uid-shared", "10.0.0.1"))
	otherService.Endpoints[0].Conditions.Terminating = boolPtr(true)
	otherNamespace := testSlice("slice-other-namespace", "other-ns", testService, testEndpoint("uid-shared", "10.0.0.1"))
	otherNamespace.Endpoints[0].Conditions.Ready = boolPtr(false)
	target := testSlice("slice-target", testNamespace, testService, testEndpoint("uid-shared", "10.0.0.1"))
	got, _ := collectInstances([]*discoveryv1.EndpointSlice{otherService, otherNamespace, target},
		testNamespace, testService, testPortName, testCapacity)
	want := []workerregistry.Instance{{ID: "uid-shared", Addr: "10.0.0.1:50051", Capacity: testCapacity}}
	if !sameInstances(got, want) {
		t.Fatalf("collectInstances(isolation) = %+v, want %+v", got, want)
	}
}

func TestCollectInstancesNilAndEmpty(t *testing.T) {
	for _, slices := range [][]*discoveryv1.EndpointSlice{nil, {}} {
		got, skipped := collectInstances(slices, testNamespace, testService, testPortName, testCapacity)
		if len(got) != 0 || skipped != 0 {
			t.Fatalf("collectInstances(%v) = (%+v, %d), want empty", slices, got, skipped)
		}
	}
}

func sameInstances(a, b []workerregistry.Instance) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}
