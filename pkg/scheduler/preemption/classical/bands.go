/*
Copyright The Kubernetes Authors.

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

package classical

import (
	"iter"

	"github.com/go-logr/logr"

	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta2"
	"sigs.k8s.io/kueue/pkg/util/priority"
	"sigs.k8s.io/kueue/pkg/workload"
)

// Band is a group of consecutive candidates that partial preemption may shrink
// together. It is narrower than a segment: the candidates must also have the
// same effective priority, so that a shrink cannot make the strategy reorder
// them.
type Band struct {
	// Candidates walks the candidates of the band, restarting at its head on
	// every call.
	Candidates iter.Seq2[*workload.Info, string]
}

// bandMember is a candidate as the cursor returns it.
type bandMember struct {
	wl *workload.Info
	// reason is the preemption reason of the candidate.
	reason string
	// segment is the segment of the candidate.
	segment int
}

// segmentCursor is what iterBands needs from a candidate iterator: a position
// that it can rewind to, so that a band can be walked more than once without
// materializing it.
type segmentCursor interface {
	Reset()
	// save returns a function restoring the position the cursor had when save
	// was called.
	save() func()
	// peek returns the candidate at the cursor, without consuming it.
	peek(borrow bool) (member bandMember, advance func(), ok bool)
}

// bandMatcher decides which candidates belong to the band whose head it was
// built from.
type bandMatcher struct {
	log     logr.Logger
	enabled bool
	segment int
	// priority is the effective priority of the band head.
	priority int64
	// usageTierByCQ is the LocalQueue fair sharing usage tier of each
	// ClusterQueue in the band, when AdmissionFairSharing is enabled.
	usageTierByCQ map[kueue.ClusterQueueReference]float64
}

func newBandMatcher(log logr.Logger, enabledAfs bool, first bandMember) *bandMatcher {
	return &bandMatcher{
		log:      log,
		enabled:  enabledAfs,
		segment:  first.segment,
		priority: priority.EffectivePriority(log, first.wl.Obj),
	}
}

// admit reports whether m belongs to the band, and remembers its ClusterQueue
// usage tier if so.
func (b *bandMatcher) admit(m bandMember) bool {
	if m.segment != b.segment || priority.EffectivePriority(b.log, m.wl.Obj) != b.priority {
		return false
	}
	if b.enabled && m.wl.LocalQueueFSUsage != nil {
		usage := *m.wl.LocalQueueFSUsage
		if seen, found := b.usageTierByCQ[m.wl.ClusterQueue]; found {
			return seen == usage
		}
		if b.usageTierByCQ == nil {
			b.usageTierByCQ = make(map[kueue.ClusterQueueReference]float64)
		}
		b.usageTierByCQ[m.wl.ClusterQueue] = usage
	}
	return true
}

// iterBands splits the candidates of the cursor into bands, in the order in
// which the cursor returns them.
func iterBands(cursor segmentCursor, log logr.Logger, enabledAfs bool, borrow bool) iter.Seq[Band] {
	return func(yield func(Band) bool) {
		cursor.Reset()
		for {
			head, _, ok := cursor.peek(borrow)
			if !ok {
				return
			}
			restoreBandStart := cursor.save()
			matcher := newBandMatcher(log, enabledAfs, head)
			walk := func(yieldCandidate func(*workload.Info, string) bool) {
				for {
					m, advance, ok := cursor.peek(borrow)
					if !ok || !matcher.admit(m) {
						return
					}
					advance()
					if yieldCandidate != nil && !yieldCandidate(m.wl, m.reason) {
						return
					}
				}
			}
			band := Band{
				Candidates: func(yieldCandidate func(*workload.Info, string) bool) {
					restoreBandStart()
					matcher = newBandMatcher(log, enabledAfs, head)
					walk(yieldCandidate)
				},
			}
			if !yield(band) {
				return
			}
			// Consume the rest of the band, whether the consumer walked it or not.
			walk(nil)
		}
	}
}
