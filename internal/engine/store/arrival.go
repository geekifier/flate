package store

import "github.com/home-operations/flate/pkg/manifest"

// deferArrivalLocked records an inclusion arrival that the producer's next publication delivers.
func (sh *shard) deferArrivalLocked(s *Store, id manifest.NamedResource) {
	if sh.arrivalDeferredLocked(id) {
		return
	}
	if sh.deferredArrivals == nil {
		sh.deferredArrivals = make(map[manifest.NamedResource]struct{})
	}
	sh.deferredArrivals[id] = struct{}{}
	s.arrivals.Add(1)
}

func (sh *shard) arrivalDeferredLocked(id manifest.NamedResource) bool {
	if len(sh.deferredArrivals) == 0 {
		return false
	}
	_, deferred := sh.deferredArrivals[id]
	return deferred
}

// settleArrivalLocked drops a deferred arrival once an event delivers it.
func (sh *shard) settleArrivalLocked(s *Store, id manifest.NamedResource) {
	if sh.arrivalDeferredLocked(id) {
		delete(sh.deferredArrivals, id)
		s.arrivals.Add(-1)
	}
}

// deliverArrivals wakes the producer's children whose deferred arrival the publication did not
// deliver. changedDelivered reports that the publication already fired every changed child.
func (s *Store) deliverArrivals(proposal *Emission, changedDelivered bool) {
	if s.arrivals.Load() == 0 {
		return
	}
	for i := range proposal.entries {
		a := &proposal.entries[i]
		id := a.child.Obj.Named()
		sh := s.shardFor(id)
		sh.mu.Lock()
		var dispatch eventDispatch
		if obj := sh.objectLocked(id); sh.arrivalDeferredLocked(id) && obj != nil && !sh.cells[id].hidden {
			sh.settleArrivalLocked(s, id)
			if !changedDelivered || !a.changed {
				dispatch = fireUnderLock(s, EventObjectAdded, id)
				dispatch.payload = obj
			}
		}
		sh.mu.Unlock()
		dispatch.run()
	}
}
