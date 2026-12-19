package rust

import (
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"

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
	},
	ConditionDegraded: {
		"BelowFloor":     corev1.EventTypeWarning,
		"AtOrAboveFloor": corev1.EventTypeNormal,
	},
	ConditionClusterSettings: {
		"Applied":     corev1.EventTypeNormal,
		"ApplyFailed": corev1.EventTypeWarning,
	},
}

// announce records an event for each noteworthy condition whose reason
// changed in this pass. A Degraded condition seen for the first time at its
// healthy reason is not news.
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
		if old == nil && eventType == corev1.EventTypeNormal && c.Type == ConditionDegraded {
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
