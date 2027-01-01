/*
Copyright 2018 The Kubernetes Authors.
Copyright 2025 The Volcano Authors.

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

package cronjob

import (
	"context"
	"sync"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime/schema"
	vcclientset "volcano.sh/apis/pkg/client/clientset/versioned"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/workqueue"
	"k8s.io/utils/ptr"

	batchv1 "volcano.sh/apis/pkg/apis/batch/v1alpha1"
)

func TestGetJobsByCronJob(t *testing.T) {
	cronJobUID := types.UID("test-uid-123")
	cronJob := &batchv1.CronJob{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-cronjob",
			Namespace: "default",
			UID:       cronJobUID,
		},
	}

	testCases := []struct {
		name        string
		jobsToAdd   []*batchv1.Job
		expectedLen int
	}{
		{
			name: "matching controller",
			jobsToAdd: []*batchv1.Job{
				{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "job1",
						Namespace: "default",
						OwnerReferences: []metav1.OwnerReference{
							{
								APIVersion: "batch/v1",
								Kind:       "CronJob",
								Name:       "test-cronjob",
								UID:        cronJobUID,
								Controller: ptr.To(true),
							},
						},
					},
				},
				{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "job2",
						Namespace: "default",
						OwnerReferences: []metav1.OwnerReference{
							{
								APIVersion: "batch/v1",
								Kind:       "CronJob",
								Name:       "test-cronjob",
								UID:        cronJobUID,
								Controller: ptr.To(true),
							},
						},
					},
				},
			},
			expectedLen: 2,
		},
		{
			name: "non-matching controller kind",
			jobsToAdd: []*batchv1.Job{
				{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "job3",
						Namespace: "default",
						OwnerReferences: []metav1.OwnerReference{
							{
								APIVersion: "batch/v1",
								Kind:       "Deployment",
								Name:       "test-cronjob",
								UID:        cronJobUID,
								Controller: ptr.To(true),
							},
						},
					},
				},
			},
			expectedLen: 0,
		},
		{
			name: "different namespace job",
			jobsToAdd: []*batchv1.Job{
				{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "job4",
						Namespace: "other-namespace",
						OwnerReferences: []metav1.OwnerReference{
							{
								APIVersion: "batch/v1",
								Kind:       "CronJob",
								Name:       "test-cronjob",
								UID:        cronJobUID,
								Controller: ptr.To(true),
							},
						},
					},
				},
			},
			expectedLen: 0,
		},
		{
			name: "job without controller reference",
			jobsToAdd: []*batchv1.Job{
				{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "job5",
						Namespace: "default",
						OwnerReferences: []metav1.OwnerReference{
							{
								APIVersion: "batch/v1",
								Kind:       "CronJob",
								Name:       "test-cronjob",
								UID:        cronJobUID,
							},
						},
					},
				},
			},
			expectedLen: 0,
		},
		{
			name: "jobs with mismatched UIDs",
			jobsToAdd: []*batchv1.Job{
				{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "job6",
						Namespace: "default",
						OwnerReferences: []metav1.OwnerReference{
							{
								APIVersion: "batch/v1",
								Kind:       "CronJob",
								Name:       "test-cronjob",
								UID:        "different-uid",
								Controller: ptr.To(true),
							},
						},
					},
				},
			},
			expectedLen: 0,
		},
		{
			name:        "empty job list",
			jobsToAdd:   []*batchv1.Job{},
			expectedLen: 0,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			controller := newFakeController()
			for _, job := range tc.jobsToAdd {
				jobCopy := job.DeepCopy()
				if err := controller.jobInformer.Informer().GetIndexer().Add(jobCopy); err != nil {
					t.Fatalf("failed to add job to informer: %v", err)
				}
			}
			jobs, err := controller.getJobsByCronJob(cronJob)
			if err != nil {
				t.Fatalf("getJobsByCronJob returned error: %v", err)
			}
			if len(jobs) != tc.expectedLen {
				t.Errorf("expected %d jobs, got %d", tc.expectedLen, len(jobs))
				for i, job := range jobs {
					t.Logf("job[%d]: %s/%s, OwnerRef: %v", i, job.Namespace, job.Name, job.OwnerReferences)
				}
			}
		})
	}
}
func TestUpdateCronJob(t *testing.T) {
	tests := []struct {
		name                  string
		now                   time.Time
		oldCronJob            *batchv1.CronJob
		newCronJob            *batchv1.CronJob
		changeResourceVersion bool
		expectedDelay         time.Duration
	}{
		{
			name: "spec.template changed",
			now:  justTen(),
			oldCronJob: &batchv1.CronJob{
				Spec: batchv1.CronJobSpec{
					JobTemplate: batchv1.JobTemplateSpec{
						ObjectMeta: metav1.ObjectMeta{
							Labels:      map[string]string{"volcano": "yes"},
							Annotations: map[string]string{"cronjob": "yes"},
						},
					},
				},
			},
			newCronJob: &batchv1.CronJob{
				Spec: batchv1.CronJobSpec{
					JobTemplate: batchv1.JobTemplateSpec{
						ObjectMeta: metav1.ObjectMeta{
							Labels:      map[string]string{"a": "b"},
							Annotations: map[string]string{"x": "y"},
						},
					},
				},
			},
			changeResourceVersion: true,
			expectedDelay:         0 * time.Second,
		},
		{
			name: "spec.schedule changed",
			now:  justTen(),
			oldCronJob: &batchv1.CronJob{
				Spec: batchv1.CronJobSpec{
					Schedule: "0 * * * *",
					JobTemplate: batchv1.JobTemplateSpec{
						ObjectMeta: metav1.ObjectMeta{
							Labels:      map[string]string{"a": "b"},
							Annotations: map[string]string{"x": "y"},
						},
					},
				},
				Status: batchv1.CronJobStatus{
					LastScheduleTime: &metav1.Time{Time: justTen()},
				},
			},
			newCronJob: &batchv1.CronJob{
				Spec: batchv1.CronJobSpec{
					Schedule: "*/1 * * * *",
					JobTemplate: batchv1.JobTemplateSpec{
						ObjectMeta: metav1.ObjectMeta{
							Labels:      map[string]string{"a": "b"},
							Annotations: map[string]string{"x": "y"},
						},
					},
				},
				Status: batchv1.CronJobStatus{
					LastScheduleTime: &metav1.Time{Time: justTen()},
				},
			},
			changeResourceVersion: true,
			expectedDelay:         1*time.Minute + nextScheduleDelta,
		},
		{
			name: "spec.schedule with @every changed - cadence decrease",
			now:  justTen(),
			oldCronJob: &batchv1.CronJob{
				Spec: batchv1.CronJobSpec{
					Schedule: "@every 1m",
					JobTemplate: batchv1.JobTemplateSpec{
						ObjectMeta: metav1.ObjectMeta{
							Labels:      map[string]string{"a": "b"},
							Annotations: map[string]string{"x": "y"},
						},
					},
				},
				Status: batchv1.CronJobStatus{
					LastScheduleTime: &metav1.Time{Time: justTen()},
				},
			},
			newCronJob: &batchv1.CronJob{
				Spec: batchv1.CronJobSpec{
					Schedule: "@every 3m",
					JobTemplate: batchv1.JobTemplateSpec{
						ObjectMeta: metav1.ObjectMeta{
							Labels:      map[string]string{"a": "foo"},
							Annotations: map[string]string{"x": "y"},
						},
					},
				},
				Status: batchv1.CronJobStatus{
					LastScheduleTime: &metav1.Time{Time: justTen()},
				},
			},
			changeResourceVersion: true,
			expectedDelay:         3*time.Minute + nextScheduleDelta,
		},
		{
			name: "spec.schedule with @every changed - cadence increase",
			now:  justTen(),
			oldCronJob: &batchv1.CronJob{
				Spec: batchv1.CronJobSpec{
					Schedule: "@every 3m",
					JobTemplate: batchv1.JobTemplateSpec{
						ObjectMeta: metav1.ObjectMeta{
							Labels:      map[string]string{"a": "b"},
							Annotations: map[string]string{"x": "y"},
						},
					},
				},
				Status: batchv1.CronJobStatus{
					LastScheduleTime: &metav1.Time{Time: justTen()},
				},
			},
			newCronJob: &batchv1.CronJob{
				Spec: batchv1.CronJobSpec{
					Schedule: "@every 1m",
					JobTemplate: batchv1.JobTemplateSpec{
						ObjectMeta: metav1.ObjectMeta{
							Labels:      map[string]string{"a": "foo"},
							Annotations: map[string]string{"x": "y"},
						},
					},
				},
				Status: batchv1.CronJobStatus{
					LastScheduleTime: &metav1.Time{Time: justTen()},
				},
			},
			changeResourceVersion: true,
			expectedDelay:         1*time.Minute + nextScheduleDelta,
		},
		{
			name: "spec.timeZone not changed",
			now:  justTen(),
			oldCronJob: &batchv1.CronJob{
				Spec: batchv1.CronJobSpec{
					TimeZone: stringPtr("Pacific/Honolulu"),
					JobTemplate: batchv1.JobTemplateSpec{
						ObjectMeta: metav1.ObjectMeta{
							Labels:      map[string]string{"a": "b"},
							Annotations: map[string]string{"x": "y"},
						},
					},
				},
			},
			newCronJob: &batchv1.CronJob{
				Spec: batchv1.CronJobSpec{
					TimeZone: stringPtr("Pacific/Honolulu"),
					JobTemplate: batchv1.JobTemplateSpec{
						ObjectMeta: metav1.ObjectMeta{
							Labels:      map[string]string{"a": "foo"},
							Annotations: map[string]string{"x": "y"},
						},
					},
				},
			},
			changeResourceVersion: true,
			expectedDelay:         0 * time.Second,
		},
		{
			name: "spec.timeZone changed",
			now:  justTen(),
			oldCronJob: &batchv1.CronJob{
				Spec: batchv1.CronJobSpec{
					JobTemplate: batchv1.JobTemplateSpec{
						ObjectMeta: metav1.ObjectMeta{
							Labels:      map[string]string{"a": "b"},
							Annotations: map[string]string{"x": "y"},
						},
					},
				},
			},
			newCronJob: &batchv1.CronJob{
				Spec: batchv1.CronJobSpec{
					TimeZone: stringPtr("Pacific/Honolulu"),
					JobTemplate: batchv1.JobTemplateSpec{
						ObjectMeta: metav1.ObjectMeta{
							Labels:      map[string]string{"a": "foo"},
							Annotations: map[string]string{"x": "y"},
						},
					},
				},
			},
			changeResourceVersion: true,
			expectedDelay:         0 * time.Second,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			controller, _ := setupTestController()
			controller.now = func() time.Time { return tt.now }
			queue := &fakeQueue{
				TypedRateLimitingInterface: workqueue.NewTypedRateLimitingQueueWithConfig(
					workqueue.DefaultTypedControllerRateLimiter[string](),
					workqueue.TypedRateLimitingQueueConfig[string]{
						Name: "test-update-cronjob",
					},
				)}
			controller.queue = queue
			if tt.changeResourceVersion {
				tt.newCronJob.ResourceVersion = "old version"
				tt.newCronJob.ResourceVersion = "new version"
			}
			controller.updateCronJob(tt.oldCronJob, tt.newCronJob)
			if queue.delay.Seconds() != tt.expectedDelay.Seconds() {
				t.Errorf("Expected delay %#v got %#v", tt.expectedDelay.Seconds(), queue.delay.Seconds())
			}
		})
	}
}

type fakeQueue struct {
	workqueue.TypedRateLimitingInterface[string]
	delay time.Duration
	key   interface{}
}

func (f *fakeQueue) AddAfter(key string, delay time.Duration) {
	f.delay = delay
	f.key = key
}

type mapJobClient struct {
	sync.Mutex
	jobs    map[string]*batchv1.Job
	deleted []string
	failOn  string
}

func (m *mapJobClient) CreateJobClient(vcClient vcclientset.Interface, namespace string, job *batchv1.Job) (*batchv1.Job, error) {
	return job, nil
}

func (m *mapJobClient) GetJobClient(vcClient vcclientset.Interface, namespace string, name string) (*batchv1.Job, error) {
	m.Lock()
	defer m.Unlock()
	if job, ok := m.jobs[name]; ok {
		return job, nil
	}
	return nil, apierrors.NewNotFound(schema.GroupResource{Group: "batch.volcano.sh", Resource: "jobs"}, name)
}

func (m *mapJobClient) DeleteJobClient(vcClient vcclientset.Interface, namespace string, name string) error {
	m.Lock()
	defer m.Unlock()
	if m.failOn == name {
		return apierrors.NewInternalError(context.DeadlineExceeded)
	}
	if _, ok := m.jobs[name]; !ok {
		return apierrors.NewNotFound(schema.GroupResource{Group: "batch.volcano.sh", Resource: "jobs"}, name)
	}
	delete(m.jobs, name)
	m.deleted = append(m.deleted, name)
	return nil
}

func TestProcessConcurrencyPolicyReplaceMultipleActive(t *testing.T) {
	controller, _ := setupTestController()
	client := &mapJobClient{
		jobs: map[string]*batchv1.Job{
			"job-a": {ObjectMeta: metav1.ObjectMeta{Name: "job-a", Namespace: "default", UID: "uid-a"}},
			"job-b": {ObjectMeta: metav1.ObjectMeta{Name: "job-b", Namespace: "default", UID: "uid-b"}},
			"job-c": {ObjectMeta: metav1.ObjectMeta{Name: "job-c", Namespace: "default", UID: "uid-c"}},
		},
	}
	controller.jobClient = client

	cj := &batchv1.CronJob{
		ObjectMeta: metav1.ObjectMeta{Name: "cj", Namespace: "default"},
		Spec:       batchv1.CronJobSpec{ConcurrencyPolicy: batchv1.ReplaceConcurrent},
		Status: batchv1.CronJobStatus{
			Active: []corev1.ObjectReference{
				{Name: "job-a", Namespace: "default", UID: "uid-a"},
				{Name: "job-b", Namespace: "default", UID: "uid-b"},
				{Name: "job-c", Namespace: "default", UID: "uid-c"},
			},
		},
	}

	requeueAfter, updateStatus, err := controller.processConcurrencyPolicy(cj)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if requeueAfter {
		t.Errorf("expected requeueAfter=false, got true")
	}
	if !updateStatus {
		t.Errorf("expected updateStatus=true, got false")
	}
	if len(cj.Status.Active) != 0 {
		t.Errorf("expected 0 active jobs, got %d: %+v", len(cj.Status.Active), cj.Status.Active)
	}
	if len(client.deleted) != 3 {
		t.Errorf("expected 3 deleted jobs, got %d: %v", len(client.deleted), client.deleted)
	}
}

func TestProcessConcurrencyPolicyReplaceMissingJob(t *testing.T) {
	controller, _ := setupTestController()
	client := &mapJobClient{
		jobs: map[string]*batchv1.Job{
			"job-b": {ObjectMeta: metav1.ObjectMeta{Name: "job-b", Namespace: "default", UID: "uid-b"}},
		},
	}
	controller.jobClient = client

	cj := &batchv1.CronJob{
		ObjectMeta: metav1.ObjectMeta{Name: "cj", Namespace: "default"},
		Spec:       batchv1.CronJobSpec{ConcurrencyPolicy: batchv1.ReplaceConcurrent},
		Status: batchv1.CronJobStatus{
			Active: []corev1.ObjectReference{
				{Name: "job-a", Namespace: "default", UID: "uid-a"},
				{Name: "job-b", Namespace: "default", UID: "uid-b"},
			},
		},
	}

	requeueAfter, updateStatus, err := controller.processConcurrencyPolicy(cj)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if requeueAfter {
		t.Errorf("expected requeueAfter=false, got true")
	}
	if !updateStatus {
		t.Errorf("expected updateStatus=true, got false")
	}
	if len(cj.Status.Active) != 0 {
		t.Errorf("expected 0 active jobs, got %d: %+v", len(cj.Status.Active), cj.Status.Active)
	}
	if len(client.deleted) != 1 || client.deleted[0] != "job-b" {
		t.Errorf("expected [job-b] deleted, got %v", client.deleted)
	}
}

func TestProcessCronJobPersistsStatusOnPartialReplaceError(t *testing.T) {
	controller, _ := setupTestController()
	controller.now = func() time.Time { return fiveMinutesAfterTen().Add(time.Minute) }

	ownerRef := []metav1.OwnerReference{{
		APIVersion: "batch.volcano.sh/v1alpha1",
		Kind:       "CronJob",
		Name:       "cj",
		UID:        "cj-uid",
		Controller: ptr.To(true),
	}}
	jobA := &batchv1.Job{ObjectMeta: metav1.ObjectMeta{Name: "job-a", Namespace: "default", UID: "uid-a", OwnerReferences: ownerRef}}
	jobB := &batchv1.Job{ObjectMeta: metav1.ObjectMeta{Name: "job-b", Namespace: "default", UID: "uid-b", OwnerReferences: ownerRef}}
	if err := controller.jobInformer.Informer().GetIndexer().Add(jobA); err != nil {
		t.Fatalf("failed to add job-a: %v", err)
	}
	if err := controller.jobInformer.Informer().GetIndexer().Add(jobB); err != nil {
		t.Fatalf("failed to add job-b: %v", err)
	}

	client := &mapJobClient{
		jobs: map[string]*batchv1.Job{
			"job-a": jobA,
			"job-b": jobB,
		},
		failOn: "job-b",
	}
	controller.jobClient = client

	cj := &batchv1.CronJob{
		ObjectMeta: metav1.ObjectMeta{Name: "cj", Namespace: "default", UID: "cj-uid"},
		Spec: batchv1.CronJobSpec{
			Schedule:          "*/1 * * * *",
			ConcurrencyPolicy: batchv1.ReplaceConcurrent,
			JobTemplate:       batchv1.JobTemplateSpec{Spec: batchv1.JobSpec{}},
		},
		Status: batchv1.CronJobStatus{
			LastScheduleTime: &metav1.Time{Time: fiveMinutesAfterTen()},
			Active: []corev1.ObjectReference{
				{Name: "job-a", Namespace: "default", UID: "uid-a"},
				{Name: "job-b", Namespace: "default", UID: "uid-b"},
			},
		},
	}

	if err := controller.cronJobInformer.Informer().GetIndexer().Add(cj); err != nil {
		t.Fatalf("failed to add cronjob: %v", err)
	}
	if _, err := controller.vcClient.BatchV1alpha1().CronJobs("default").Create(context.Background(), cj, metav1.CreateOptions{}); err != nil {
		t.Fatalf("failed to create cronjob in fake client: %v", err)
	}

	_, err := controller.sync("default/cj")
	if err == nil {
		t.Fatalf("expected error from failing delete of job-b, got nil")
	}

	updated, getErr := controller.vcClient.BatchV1alpha1().CronJobs("default").Get(context.Background(), "cj", metav1.GetOptions{})
	if getErr != nil {
		t.Fatalf("failed to get updated cronjob: %v", getErr)
	}
	if len(updated.Status.Active) != 1 || updated.Status.Active[0].Name != "job-b" {
		t.Errorf("expected status.active to be updated to [job-b], got %+v", updated.Status.Active)
	}
}
