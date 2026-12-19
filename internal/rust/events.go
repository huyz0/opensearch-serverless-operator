package rust

import (
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/huyz0/opensearch-serverless-operator/api/v1alpha2"
)

// noteworthy are the condition states worth an event, by condition type and
// reason, with the event type each is recorded as. Every other state shows
// only in status, so a pass that changes nothing records nothing.
var noteworthy = map[string]map[string]string{
	ConditionReady: {
		"Ready":                  corev1.EventTypeNormal,
		"InvalidSpec":            corev1.EventTypeWarning,
		"CredentialsUnavailable": corev1.EventTypeWarning,
		"PrefixInUse":            corev1.EventTypeWarning,
	},
	ConditionDegraded: {
		"BelowFloor": corev1.EventTypeWarning,
	},
	ConditionClusterSettings: {
		"Applied":     corev1.EventTypeNormal,
		"ApplyFailed": corev1.EventTypeWarning,
	},
	ConditionStorage: {
		"Enabled": corev1.EventTypeNormal,
	},
	ConditionEvacuation: {
		"EvacuationBlocked": corev1.EventTypeWarning,
	},
}

// announce records an event for each noteworthy condition whose reason
// changed in this pass. BelowFloor is news only when the zone had been at its
// floor: a new instance or zone starts below it while its Pods boot.
func (r *Reconciler) announce(instance *v1alpha2.OpenSearchServerless, before *v1alpha2.OpenSearchServerlessStatus) {
	for _, c := range instance.Status.Conditions {
		eventType, ok := noteworthy[c.Type][c.Reason]
		if !ok {
			continue
		}
		old := meta.FindStatusCondition(before.Conditions, c.Type)
		if old != nil && old.Reason == c.Reason && old.Status == c.Status {
			continue
		}
		if c.Type == ConditionDegraded && (old == nil || old.Status != metav1.ConditionFalse) {
			continue
		}
		r.event(instance, eventType, c.Reason, c.Message)
	}
}

// event records one event on the instance when a recorder is set.
func (r *Reconciler) event(instance *v1alpha2.OpenSearchServerless, eventType, reason, message string) {
	if r.Recorder != nil {
		r.Recorder.Event(instance, eventType, reason, message)
	}
}
