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
	"slices"
	"testing"

	"github.com/go-logr/logr"

	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta2"
	utiltesting "sigs.k8s.io/kueue/pkg/util/testing"
	"sigs.k8s.io/kueue/pkg/workload"
)

// fakeCursor is a segmentCursor over a fixed list of members.
type fakeCursor struct {
	members []bandMember
	pos     int
}

func (c *fakeCursor) Reset() {
	c.pos = 0
}

func (c *fakeCursor) save() func() {
	pos := c.pos
	return func() { c.pos = pos }
}

func (c *fakeCursor) peek(bool) (bandMember, func(), bool) {
	if c.pos >= len(c.members) {
		return bandMember{}, nil, false
	}
	return c.members[c.pos], func() { c.pos++ }, true
}

// member returns a bandMember for a workload of the given ClusterQueue, priority
// and segment. A nil usage leaves the fair sharing usage unset.
func member(t *testing.T, name, clusterQueue string, priority int32, usage *float64, segment int) bandMember {
	t.Helper()
	info := candidateInfo(t, name, clusterQueue, priority)
	info.LocalQueueFSUsage = usage
	return bandMember{wl: info, reason: "test", segment: segment}
}

// collectBands walks the bands, reading every candidate of each band, and
// returns their names.
func collectBands(cursor segmentCursor, log logr.Logger, afs, borrow bool) [][]string {
	var bands [][]string
	for band := range iterBands(cursor, log, afs, borrow) {
		var names []string
		for wl, _ := range band.Candidates {
			names = append(names, wl.Obj.Name)
		}
		bands = append(bands, names)
	}
	return bands
}

func TestIterBands(t *testing.T) {
	_, log := utiltesting.ContextWithLog(t)

	cases := map[string]struct {
		members []bandMember
		afs     bool
		want    [][]string
	}{
		"no candidates": {
			members: nil,
			want:    nil,
		},
		"candidates that match stay in one band": {
			members: []bandMember{
				member(t, "a", preemptorCQName, 1, nil, 0),
				member(t, "b", preemptorCQName, 1, nil, 0),
				member(t, "c", preemptorCQName, 1, nil, 0),
			},
			want: [][]string{{"a", "b", "c"}},
		},
		"a segment change starts a new band": {
			members: []bandMember{
				member(t, "a", preemptorCQName, 1, nil, 0),
				member(t, "b", preemptorCQName, 1, nil, 1),
				member(t, "c", preemptorCQName, 1, nil, 1),
			},
			want: [][]string{{"a"}, {"b", "c"}},
		},
		"a priority change starts a new band": {
			members: []bandMember{
				member(t, "a", preemptorCQName, 1, nil, 0),
				member(t, "b", preemptorCQName, 2, nil, 0),
				member(t, "c", preemptorCQName, 1, nil, 0),
			},
			want: [][]string{{"a"}, {"b"}, {"c"}},
		},
		"a segment change and a priority change start a new band": {
			members: []bandMember{
				member(t, "a", preemptorCQName, 1, nil, 0),
				member(t, "b", preemptorCQName, 1, nil, 0),
				member(t, "c", preemptorCQName, 1, nil, 3),
				member(t, "d", preemptorCQName, 2, nil, 3),
			},
			want: [][]string{{"a", "b"}, {"c"}, {"d"}},
		},
		"without fair sharing the usage tiers do not split a band": {
			members: []bandMember{
				member(t, "a", preemptorCQName, 1, new(0.1), 0),
				member(t, "b", preemptorCQName, 1, new(0.9), 0),
			},
			afs:  false,
			want: [][]string{{"a", "b"}},
		},
		"with fair sharing a usage change of the same ClusterQueue starts a new band": {
			members: []bandMember{
				member(t, "a", preemptorCQName, 1, new(0.1), 0),
				member(t, "b", preemptorCQName, 1, new(0.9), 0),
			},
			afs:  true,
			want: [][]string{{"a"}, {"b"}},
		},
		"with fair sharing a band keeps the usage tier of every ClusterQueue": {
			members: []bandMember{
				member(t, "a", preemptorCQName, 1, new(0.1), 0),
				member(t, "b", otherCQName, 1, new(0.5), 0),
				member(t, "c", preemptorCQName, 1, new(0.1), 0),
			},
			afs:  true,
			want: [][]string{{"a", "b", "c"}},
		},
		"with fair sharing a ClusterQueue with a second usage tier starts a new band": {
			members: []bandMember{
				member(t, "a", preemptorCQName, 1, new(0.1), 0),
				member(t, "b", otherCQName, 1, new(0.5), 0),
				member(t, "c", otherCQName, 1, new(0.6), 0),
			},
			afs:  true,
			want: [][]string{{"a", "b"}, {"c"}},
		},
		"with fair sharing a candidate without usage does not set the tier of its ClusterQueue": {
			members: []bandMember{
				member(t, "a", preemptorCQName, 1, nil, 0),
				member(t, "b", preemptorCQName, 1, new(0.3), 0),
			},
			afs:  true,
			want: [][]string{{"a", "b"}},
		},
	}

	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			got := collectBands(&fakeCursor{members: tc.members}, log, tc.afs, false)
			if !slices.EqualFunc(got, tc.want, slices.Equal) {
				t.Errorf("bands = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestIterBandsWalk(t *testing.T) {
	_, log := utiltesting.ContextWithLog(t)

	// Two bands: [a, b] and [c, d].
	members := []bandMember{
		member(t, "a", preemptorCQName, 1, nil, 0),
		member(t, "b", preemptorCQName, 1, nil, 0),
		member(t, "c", preemptorCQName, 2, nil, 0),
		member(t, "d", preemptorCQName, 2, nil, 0),
	}
	names := func(band Band) []string {
		var names []string
		for wl, _ := range band.Candidates {
			names = append(names, wl.Obj.Name)
		}
		return names
	}

	t.Run("Candidates restarts at the head of the band on every walk", func(t *testing.T) {
		for band := range iterBands(&fakeCursor{members: members}, log, false, false) {
			if got, want := names(band), []string{"a", "b"}; !slices.Equal(got, want) {
				t.Fatalf("first walk of first band = %v, want %v", got, want)
			}
			if got, want := names(band), []string{"a", "b"}; !slices.Equal(got, want) {
				t.Fatalf("second walk of first band = %v, want %v", got, want)
			}
			return
		}
		t.Fatal("no bands")
	})

	t.Run("a band walked only in part leaves its remainder to the next band", func(t *testing.T) {
		var got [][]string
		for band := range iterBands(&fakeCursor{members: members}, log, false, false) {
			// Take the head of the band only. The outer iterator consumes the rest
			// of the band before returning the next one.
			head := ""
			for wl, _ := range band.Candidates {
				head = wl.Obj.Name
				break
			}
			got = append(got, []string{head})
		}
		want := [][]string{{"a"}, {"c"}}
		if !slices.EqualFunc(got, want, slices.Equal) {
			t.Errorf("bands = %v, want %v", got, want)
		}
	})

	t.Run("the iterator stops when the consumer stops", func(t *testing.T) {
		count := 0
		for range iterBands(&fakeCursor{members: members}, log, false, false) {
			count++
			break
		}
		if count != 1 {
			t.Errorf("bands after break = %d, want 1", count)
		}
	})
}

// TestCacheIteratorBands covers the interplay of iterBands with the bucket
// cursors of the real iterator.
func TestCacheIteratorBands(t *testing.T) {
	cases := map[string]struct {
		segments [numSegments][]*bucket
		want     [][]string
	}{
		"a priority change inside a bucket starts a new band": {
			segments: func() [numSegments][]*bucket {
				var s [numSegments][]*bucket
				a := candidateInfo(t, "a", preemptorCQName, 1)
				b := candidateInfo(t, "b", preemptorCQName, 1)
				c := candidateInfo(t, "c", preemptorCQName, 2)
				s[0] = []*bucket{segmentBucket([]*workload.Info{a, b, c}, false)}
				return s
			}(),
			want: [][]string{{"a", "b"}, {"c"}},
		},
		"buckets of the same segment are merged in comparator order before banding": {
			segments: func() [numSegments][]*bucket {
				var s [numSegments][]*bucket
				a := candidateInfo(t, "a", preemptorCQName, 1)
				b := candidateInfo(t, "b", preemptorCQName, 1)
				s[0] = []*bucket{
					segmentBucket([]*workload.Info{a}, false),
					segmentBucket([]*workload.Info{b}, false),
				}
				return s
			}(),
			want: [][]string{{"a", "b"}},
		},
		"a later segment starts a new band even with the same priority": {
			segments: func() [numSegments][]*bucket {
				var s [numSegments][]*bucket
				a := candidateInfo(t, "a", preemptorCQName, 1)
				b := candidateInfo(t, "b", preemptorCQName, 1)
				s[0] = []*bucket{segmentBucket([]*workload.Info{a}, false)}
				s[3] = []*bucket{segmentBucket([]*workload.Info{b}, false)}
				return s
			}(),
			want: [][]string{{"a"}, {"b"}},
		},
	}

	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			it := &cacheCandidateIterator{
				segments:               tc.segments,
				cmp:                    byName,
				hierarchicalReclaimCtx: preemptorCtx(t, 10, kueue.PreemptionPolicyAny, kueue.PreemptionPolicyNever, nil),
			}
			// The bands must come out in the order of Next and cover every
			// candidate.
			var flat []string
			for _, band := range collectBands(it, it.hierarchicalReclaimCtx.Log, false, false) {
				flat = append(flat, band...)
			}
			it.Reset()
			if got := drainIter(it, false); !slices.Equal(flat, got) {
				t.Errorf("banded candidates = %v, want the Next order %v", flat, got)
			}
			it.Reset()
			if got := collectBands(it, it.hierarchicalReclaimCtx.Log, false, false); !slices.EqualFunc(got, tc.want, slices.Equal) {
				t.Errorf("bands = %v, want %v", got, tc.want)
			}
		})
	}
}
