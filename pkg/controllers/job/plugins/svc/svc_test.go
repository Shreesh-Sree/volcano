/*
Copyright 2026 The Volcano Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package svc

import (
	"context"
	"errors"
	"testing"

	v1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"

	batch "volcano.sh/apis/pkg/apis/batch/v1alpha1"
	pluginsinterface "volcano.sh/volcano/pkg/controllers/job/plugins/interface"
)

func TestOnJobDeleteRetainsControlledResourcesUntilNetworkPolicyDeleted(t *testing.T) {
	kubeClient := fake.NewSimpleClientset()
	failDelete := true
	kubeClient.PrependReactor("delete", "networkpolicies", func(action k8stesting.Action) (bool, runtime.Object, error) {
		if failDelete {
			return true, nil, errors.New("transient api error")
		}
		return false, nil, nil
	})

	plugin := New(pluginsinterface.PluginClientset{KubeClients: kubeClient}, nil)
	job := &batch.Job{
		ObjectMeta: metav1.ObjectMeta{Name: "test-job", Namespace: "default"},
		Spec: batch.JobSpec{
			Tasks: []batch.TaskSpec{{Name: "worker", Replicas: 1}},
		},
		Status: batch.JobStatus{
			ControlledResources: map[string]string{},
		},
	}

	if err := plugin.OnJobAdd(job); err != nil {
		t.Fatalf("OnJobAdd failed: %v", err)
	}
	if job.Status.ControlledResources["plugin-svc"] != "svc" {
		t.Fatalf("expected plugin-svc in ControlledResources after OnJobAdd")
	}

	// First delete fails on NetworkPolicy: ControlledResources must be retained so retry works.
	if err := plugin.OnJobDelete(job); err == nil {
		t.Fatalf("expected OnJobDelete to fail when NetworkPolicy delete fails")
	}
	if job.Status.ControlledResources["plugin-svc"] != "svc" {
		t.Fatalf("expected plugin-svc to remain in ControlledResources after failed NetworkPolicy delete")
	}

	// Retry succeeds and deletes the NetworkPolicy.
	failDelete = false
	if err := plugin.OnJobDelete(job); err != nil {
		t.Fatalf("OnJobDelete retry failed: %v", err)
	}
	if _, exists := job.Status.ControlledResources["plugin-svc"]; exists {
		t.Fatalf("expected plugin-svc to be removed from ControlledResources after successful delete")
	}

	_, err := kubeClient.NetworkingV1().NetworkPolicies("default").Get(context.TODO(), "test-job", metav1.GetOptions{})
	if !apierrors.IsNotFound(err) {
		t.Fatalf("expected NetworkPolicy to be deleted, got err=%v", err)
	}
}

func TestOnJobAddCreatesServiceAndNetworkPolicy(t *testing.T) {
	kubeClient := fake.NewSimpleClientset()
	plugin := New(pluginsinterface.PluginClientset{KubeClients: kubeClient}, nil)
	job := &batch.Job{
		ObjectMeta: metav1.ObjectMeta{Name: "svc-job", Namespace: "default"},
		Spec: batch.JobSpec{
			Tasks: []batch.TaskSpec{{Name: "t", Replicas: 2}},
		},
		Status: batch.JobStatus{
			ControlledResources: map[string]string{},
		},
	}

	if err := plugin.OnJobAdd(job); err != nil {
		t.Fatalf("OnJobAdd failed: %v", err)
	}

	if _, err := kubeClient.CoreV1().ConfigMaps("default").Get(context.TODO(), "svc-job-svc", metav1.GetOptions{}); err != nil {
		t.Fatalf("expected ConfigMap svc-job-svc: %v", err)
	}
	svcObj, err := kubeClient.CoreV1().Services("default").Get(context.TODO(), "svc-job", metav1.GetOptions{})
	if err != nil || svcObj.Spec.ClusterIP != v1.ClusterIPNone {
		t.Fatalf("expected headless Service svc-job, got svc=%v err=%v", svcObj, err)
	}
	npObj, err := kubeClient.NetworkingV1().NetworkPolicies("default").Get(context.TODO(), "svc-job", metav1.GetOptions{})
	if err != nil || len(npObj.Spec.PolicyTypes) != 1 || npObj.Spec.PolicyTypes[0] != networkingv1.PolicyTypeIngress {
		t.Fatalf("expected ingress NetworkPolicy svc-job, got np=%v err=%v", npObj, err)
	}
}
