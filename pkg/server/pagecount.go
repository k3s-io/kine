package server

import "sync"

// maxPageCounts is the number of pages for which the remaining count is retained.
const maxPageCounts = 1024

// pageKey identifies a range request for the page of keys that starts at key.
type pageKey struct {
	key      string
	end      string
	revision int64
}

// pageCounts retains the number of keys that remained in a range following a page of
// a paginated list, for use by the request for the next page.
//
// The count of the keys in a range at a given revision does not change, and each
// page starts immediately after the last key of the previous page, so the count for
// a page is the count for the previous page less the number of keys it returned.
// This avoids counting all the remaining keys in the range again for every page.
type pageCounts struct {
	sync.Mutex
	counts map[pageKey]int64
	pages  [maxPageCounts]pageKey
	next   int
}

// get returns the count for the page, if it is known.
func (p *pageCounts) get(page pageKey) (int64, bool) {
	p.Lock()
	defer p.Unlock()
	count, ok := p.counts[page]
	return count, ok
}

// put stores the count for the page, replacing the oldest stored count.
func (p *pageCounts) put(page pageKey, count int64) {
	p.Lock()
	defer p.Unlock()
	if p.counts == nil {
		p.counts = make(map[pageKey]int64, maxPageCounts)
	}
	delete(p.counts, p.pages[p.next])
	p.pages[p.next] = page
	p.counts[page] = count
	p.next = (p.next + 1) % maxPageCounts
}
