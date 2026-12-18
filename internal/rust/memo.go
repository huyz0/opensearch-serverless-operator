package rust

import (
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

// expectWithin is how long a Pod create or delete may take to show in the
// cache before a pass stops reading Pods around it; past it, the next
// direct read is the truth anyway.
const expectWithin = 30 * time.Second

// recheckEvery is how often a pass re-reads what only a person changes
// between rollouts: the pinned Secrets and the node's membership access.
const recheckEvery = 30 * time.Second

// memo is what the reconciler remembers per instance between passes. The
// controller never runs two passes of one instance at once, but passes of
// different instances run in parallel, so the maps are locked.
type memo struct {
	mu sync.Mutex
	m  map[types.UID]*instanceMemo
}

type instanceMemo struct {
	// name is the instance's, so a pass that finds it gone can forget it.
	name types.NamespacedName
	// settingsFailedAt holds back the next PUT after a failure.
	settingsFailedAt time.Time
	// adminChecked is the admin Secret UID whose password was checked
	// against its hash. The Secret is immutable, so one bcrypt comparison
	// per UID is enough.
	adminChecked types.UID
	// secrets are the pinned Secrets as last read, until secretsAt plus
	// recheckEvery, for the spec generation that named them.
	secrets           *pinned
	secretsAt         time.Time
	secretsGeneration int64
	// accessAt is when the node's membership access was last found intact.
	accessAt time.Time
	// created and deleted are the Pod changes the cache must show before a
	// pass plans from it, made at changedAt.
	created   string
	deleted   types.UID
	changedAt time.Time
}

// pinned is what pinnedSecrets returns.
type pinned struct {
	credentials string
	admin       *adminCredentials
}

// with runs f on the instance's memo under the lock.
func (m *memo) with(instance metav1.Object, f func(*instanceMemo)) {
	uid := instance.GetUID()
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.m == nil {
		m.m = map[types.UID]*instanceMemo{}
	}
	im := m.m[uid]
	if im == nil {
		im = &instanceMemo{name: types.NamespacedName{Namespace: instance.GetNamespace(), Name: instance.GetName()}}
		// An instance deleted and recreated under its name between two
		// passes is never seen gone: drop the old one here.
		for old, other := range m.m {
			if other.name == im.name {
				delete(m.m, old)
			}
		}
		m.m[uid] = im
	}
	f(im)
}

// forget drops what is remembered for an instance name: it was deleted,
// and the next instance of that name has another UID. It holds Secret
// values, so nothing is kept for an instance that is gone.
func (m *memo) forget(name types.NamespacedName) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for uid, im := range m.m {
		if im.name == name {
			delete(m.m, uid)
		}
	}
}

// size is how many instances are remembered.
func (m *memo) size() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.m)
}

// expected reports whether the cached Pods already show the last create
// and delete. A deleted Pod counts as shown once it is gone or terminating.
func (im *instanceMemo) expected(pods []*corev1.Pod) bool {
	created := im.created == ""
	deleted := true
	for _, pod := range pods {
		if pod.Name == im.created {
			created = true
		}
		if pod.UID == im.deleted && pod.DeletionTimestamp == nil {
			deleted = false
		}
	}
	return created && deleted
}
