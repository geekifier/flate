package store

import (
	"testing"

	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/pkg/manifest"
)

// An inclusion that waits for its producer MUST wake the child exactly once when the producer's
// next publication keeps the stored declaration, whether it replaces or re-emits the inventory.
func TestSetIncluded_DeferredArrivalWakesOnUnchangedPublication(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name    string
		sibling bool
	}{
		{name: "replacement", sibling: true},
		{name: "stable", sibling: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			s := New()
			owner := ownerID("owner")
			s.AddObject(&manifest.Kustomization{Name: owner.Name, Namespace: owner.Namespace})
			child := emissionChild("child", "same")
			id := child.Obj.Named()
			accept(t, s, owner, &Emission{
				Children:  []Child{child},
				Manifests: testutil.DocumentOccurrences([]map[string]any{child.Doc}),
				Complete:  true,
			})
			s.SetIncluded(id, false, 0)

			var arrivals int
			unsubscribe := s.AddListener(EventObjectAdded, func(got manifest.NamedResource, _ any) {
				if got == id {
					arrivals++
				}
			}, false)
			defer unsubscribe()

			s.SetIncluded(id, true, DemandOrdinary, InclusionEvidence{Incoming: emissionChild("child", "same").Obj})
			assert.Equal(t, arrivals, 0)

			children := []Child{child}
			if tc.sibling {
				children = append(children, emissionChild("sibling", "new"))
			}
			docs := make([]map[string]any, 0, len(children))
			for _, c := range children {
				docs = append(docs, c.Doc)
			}
			for range 2 {
				accept(t, s, owner, &Emission{
					Children:  children,
					Manifests: testutil.DocumentOccurrences(docs),
					Complete:  true,
				})
				assert.Equal(t, s.GetObject(id), child.Obj)
				assert.Equal(t, arrivals, 1)
			}
		})
	}
}
