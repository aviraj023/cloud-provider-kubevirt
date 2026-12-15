package provider

import (
	"context"
	"errors"

	mockclient "kubevirt.io/cloud-provider-kubevirt/pkg/provider/mock/client"

	"github.com/golang/mock/gomock"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/utils/pointer"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

var _ = Describe("LoadBalancer source ranges and externalIPs", func() {

	var (
		c    *mockclient.MockClient
		ctrl *gomock.Controller
		ctx  context.Context
		lb   *loadbalancer

		lbKey      = client.ObjectKey{Name: lbServiceName, Namespace: lbServiceNamespace}
		infraPorts = []corev1.ServicePort{
			{Name: "port1", Protocol: corev1.ProtocolTCP, Port: 80, TargetPort: intstr.FromInt(30001)},
		}
	)

	tenantService := func(sourceRanges []string, annotation string, externalIPs []string) *corev1.Service {
		svc := &corev1.Service{
			ObjectMeta: metav1.ObjectMeta{
				Name: "service1",
				UID:  types.UID("f6ebf172-2bb1-11e9-b210-d663bd873d93"),
			},
			Spec: corev1.ServiceSpec{
				Type:                     corev1.ServiceTypeLoadBalancer,
				Ports:                    []corev1.ServicePort{{Name: "port1", Protocol: corev1.ProtocolTCP, Port: 80, NodePort: 30001}},
				LoadBalancerSourceRanges: sourceRanges,
				ExternalIPs:              externalIPs,
			},
		}
		if annotation != "" {
			svc.Annotations = map[string]string{corev1.AnnotationLoadBalancerSourceRangesKey: annotation}
		}
		return svc
	}

	infraService := func(tenant *corev1.Service, sourceRanges, externalIPs []string) *corev1.Service {
		svc := generateInfraService(tenant, infraPorts)
		svc.Spec.LoadBalancerSourceRanges = sourceRanges
		svc.Spec.ExternalIPs = externalIPs
		return svc
	}

	expectGet := func(svc *corev1.Service) {
		c.EXPECT().Get(ctx, lbKey, gomock.AssignableToTypeOf(&corev1.Service{})).
			Do(func(_ context.Context, _ client.ObjectKey, obj client.Object, _ ...client.GetOption) {
				svc.DeepCopyInto(obj.(*corev1.Service))
			})
	}

	captureUpdate := func() *corev1.Service {
		updated := &corev1.Service{}
		c.EXPECT().Update(ctx, gomock.AssignableToTypeOf(&corev1.Service{})).
			Do(func(_ context.Context, obj client.Object, _ ...client.UpdateOption) {
				obj.(*corev1.Service).DeepCopyInto(updated)
			})
		return updated
	}

	BeforeEach(func() {
		ctrl, ctx = gomock.WithContext(context.Background(), GinkgoT())
		c = mockclient.NewMockClient(ctrl)
		lb = &loadbalancer{
			namespace: lbServiceNamespace,
			client:    c,
			config: LoadBalancerConfig{
				CreationPollInterval: pointer.Int(1),
				CreationPollTimeout:  pointer.Int(5),
			},
		}
	})

	AfterEach(func() {
		ctrl.Finish()
	})

	DescribeTable("creating the infra Service",
		func(tenant *corev1.Service, expectedRanges []string) {
			c.EXPECT().Get(ctx, lbKey, gomock.AssignableToTypeOf(&corev1.Service{})).Return(notFoundErr)

			created := &corev1.Service{}
			c.EXPECT().Create(ctx, gomock.AssignableToTypeOf(&corev1.Service{})).
				Do(func(_ context.Context, obj client.Object, _ ...client.CreateOption) {
					obj.(*corev1.Service).DeepCopyInto(created)
				})

			ready := generateInfraService(tenant, infraPorts)
			ready.Status.LoadBalancer.Ingress = []corev1.LoadBalancerIngress{{IP: "192.0.2.10"}}
			expectGet(ready)

			_, err := lb.EnsureLoadBalancer(ctx, clusterName, tenant, nil)
			Expect(err).NotTo(HaveOccurred())
			Expect(created.Spec.LoadBalancerSourceRanges).To(Equal(expectedRanges))
			Expect(created.Spec.ExternalIPs).To(BeEmpty())
		},
		Entry("copies source ranges sorted",
			tenantService([]string{"203.0.113.0/24", "198.51.100.7/32"}, "", nil),
			[]string{"198.51.100.7/32", "203.0.113.0/24"}),
		Entry("falls back to the legacy annotation",
			tenantService(nil, " 198.51.100.0/24 , 192.0.2.0/24 ", nil),
			[]string{"192.0.2.0/24", "198.51.100.0/24"}),
		Entry("prefers the field over the annotation",
			tenantService([]string{"198.51.100.0/24"}, "192.0.2.0/24", nil),
			[]string{"198.51.100.0/24"}),
		Entry("leaves source ranges unset when none are requested",
			tenantService(nil, "", nil),
			nil),
		Entry("does not copy externalIPs",
			tenantService(nil, "", []string{"203.0.113.50"}),
			nil),
	)

	It("does not create the infra Service when the source ranges are invalid", func() {
		c.EXPECT().Get(ctx, lbKey, gomock.AssignableToTypeOf(&corev1.Service{})).Return(notFoundErr)

		_, err := lb.EnsureLoadBalancer(ctx, clusterName, tenantService([]string{"not-a-cidr"}, "", nil), nil)
		Expect(err).To(HaveOccurred())
	})

	DescribeTable("reconciling an existing infra Service",
		func(tenant, existing *corev1.Service, expectedRanges []string) {
			expectGet(existing)
			updated := captureUpdate()

			_, err := lb.EnsureLoadBalancer(ctx, clusterName, tenant, nil)
			Expect(err).NotTo(HaveOccurred())
			Expect(updated.Spec.LoadBalancerSourceRanges).To(Equal(expectedRanges))
			Expect(updated.Spec.ExternalIPs).To(BeEmpty())
		},
		Entry("syncs changed source ranges",
			tenantService([]string{"198.51.100.0/24"}, "", nil),
			infraService(tenantService(nil, "", nil), []string{"192.0.2.0/24"}, nil),
			[]string{"198.51.100.0/24"}),
		Entry("removes source ranges the tenant removed",
			tenantService(nil, "", nil),
			infraService(tenantService(nil, "", nil), []string{"192.0.2.0/24"}, nil),
			nil),
		Entry("removes externalIPs copied by an older version",
			tenantService(nil, "", []string{"203.0.113.50"}),
			infraService(tenantService(nil, "", nil), nil, []string{"203.0.113.50"}),
			nil),
	)

	It("does not update an infra Service that is already in sync", func() {
		tenant := tenantService([]string{"198.51.100.0/24"}, "", nil)
		expectGet(infraService(tenant, []string{"198.51.100.0/24"}, nil))

		_, err := lb.EnsureLoadBalancer(ctx, clusterName, tenant, nil)
		Expect(err).NotTo(HaveOccurred())
	})

	It("keeps the current source ranges but still removes externalIPs when the ranges are invalid", func() {
		tenant := tenantService(nil, ",", nil)
		expectGet(infraService(tenant, []string{"192.0.2.0/24"}, []string{"203.0.113.50"}))
		updated := captureUpdate()

		_, err := lb.EnsureLoadBalancer(ctx, clusterName, tenant, nil)
		Expect(err).To(HaveOccurred())
		Expect(updated.Spec.LoadBalancerSourceRanges).To(Equal([]string{"192.0.2.0/24"}))
		Expect(updated.Spec.ExternalIPs).To(BeEmpty())
	})

	It("returns the error when the update fails", func() {
		tenant := tenantService([]string{"198.51.100.0/24"}, "", nil)
		expectGet(infraService(tenant, nil, nil))
		updateErr := errors.New("update failed")
		c.EXPECT().Update(ctx, gomock.AssignableToTypeOf(&corev1.Service{})).Return(updateErr)

		_, err := lb.EnsureLoadBalancer(ctx, clusterName, tenant, nil)
		Expect(err).To(Equal(updateErr))
	})
})
