package rust

import (
	"fmt"
	"strings"
	"unicode"

	corev1 "k8s.io/api/core/v1"
)

// crashMessageBytes bounds the node output a status message repeats.
const crashMessageBytes = 300

// nodeRefusalPrefix starts every line the node prints when it refuses to
// start or stops on an error. Only such lines are quoted into status, which
// more users can read than can read Pod logs.
const nodeRefusalPrefix = "opensearch-serverless node:"

// crashing describes the first unready Pod at the revision that cannot
// start or keeps failing: one the scheduler found no node for, one whose
// image or Secret the kubelet cannot get, or one whose node or plugin copy is
// crash-looping (waiting to restart or just exited after a non-zero exit).
// It returns "" when none is. Without this the instance would only report
// that it waits for the Pod.
func crashing(groups []Group, revision string) string {
	for _, g := range groups {
		for _, pod := range g.live() {
			if pod.Labels[LabelRevision] != revision {
				continue
			}
			if _, ready := readySince(pod); ready {
				continue
			}
			for _, c := range pod.Status.Conditions {
				if c.Type == corev1.PodScheduled && c.Status == corev1.ConditionFalse && c.Reason == corev1.PodReasonUnschedulable {
					return "Pod " + pod.Name + " cannot be scheduled: " + clean(c.Message)
				}
			}
			statuses := append(append([]corev1.ContainerStatus{}, pod.Status.InitContainerStatuses...), pod.Status.ContainerStatuses...)
			for _, c := range statuses {
				if w := c.State.Waiting; w != nil && cannotStart[w.Reason] {
					message := "Pod " + pod.Name + " cannot start: " + w.Reason
					if w.Reason != "ImagePullBackOff" {
						// The back-off text changes with every retry; the
						// reason alone keeps the status from churning.
						message += ": " + clean(w.Message)
					}
					return message
				}
				if message := crashLoop(c); message != "" {
					return "Pod " + pod.Name + " " + message
				}
			}
		}
	}
	return ""
}

// cannotStart are the kubelet's waiting reasons that do not clear by
// themselves: the image does not pull or the container cannot be created,
// as with a Secret or key that is missing.
var cannotStart = map[string]bool{
	"ErrImagePull": true, "ImagePullBackOff": true, "InvalidImageName": true,
	"CreateContainerConfigError": true, "CreateContainerError": true, "RunContainerError": true,
}

// crashLoop describes a container that is down now after a failed run, or "".
func crashLoop(c corev1.ContainerStatus) string {
	last := c.LastTerminationState.Terminated
	down := c.State.Waiting != nil || c.State.Terminated != nil
	if !down || c.RestartCount == 0 || last == nil || last.ExitCode == 0 {
		return ""
	}
	times := "times"
	if c.RestartCount == 1 {
		times = "time"
	}
	message := fmt.Sprintf("restarted %d %s, last exit %d", c.RestartCount, times, last.ExitCode)
	if last.Reason != "" && last.Reason != "Error" {
		// OOMKilled and the like: the log tail says nothing about why.
		return message + " (" + last.Reason + ")"
	}
	if line := refusal(last.Message); line != "" {
		message += ": " + line
	}
	return message
}

// refusal is the node's last refusal line in out, without control
// characters and cut to crashMessageBytes, or "" when the last line is not
// one.
func refusal(out string) string {
	lines := strings.Split(strings.TrimSpace(out), "\n")
	line := strings.TrimSpace(lines[len(lines)-1])
	if !strings.HasPrefix(line, nodeRefusalPrefix) {
		return ""
	}
	return clean(line)
}

// clean drops control characters and cuts text to crashMessageBytes.
func clean(text string) string {
	text = strings.Map(func(r rune) rune {
		if unicode.IsControl(r) {
			return -1
		}
		return r
	}, text)
	if len(text) > crashMessageBytes {
		text = strings.ToValidUTF8(text[:crashMessageBytes], "") + "..."
	}
	return text
}
