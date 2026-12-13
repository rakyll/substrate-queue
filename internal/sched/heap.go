package sched

// iheap is a binary min-heap that tells each element its position, so an
// element can be fixed or removed in O(log n) when its key changes.
type iheap[T any] struct {
	items    []T
	less     func(a, b T) bool
	setIndex func(T, int)
}

func newHeap[T any](less func(a, b T) bool, setIndex func(T, int)) *iheap[T] {
	return &iheap[T]{less: less, setIndex: setIndex}
}

func (h *iheap[T]) len() int { return len(h.items) }

func (h *iheap[T]) peek() (T, bool) {
	if len(h.items) == 0 {
		var zero T
		return zero, false
	}
	return h.items[0], true
}

func (h *iheap[T]) push(x T) {
	h.items = append(h.items, x)
	h.setIndex(x, len(h.items)-1)
	h.up(len(h.items) - 1)
}

func (h *iheap[T]) pop() (T, bool) {
	if len(h.items) == 0 {
		var zero T
		return zero, false
	}
	return h.remove(0), true
}

func (h *iheap[T]) remove(i int) T {
	n := len(h.items) - 1
	x := h.items[i]
	if i != n {
		h.swap(i, n)
	}
	var zero T
	h.items[n] = zero
	h.items = h.items[:n]
	h.setIndex(x, -1)
	if i != n {
		h.fix(i)
	}
	return x
}

func (h *iheap[T]) fix(i int) {
	if !h.down(i) {
		h.up(i)
	}
}

func (h *iheap[T]) swap(i, j int) {
	h.items[i], h.items[j] = h.items[j], h.items[i]
	h.setIndex(h.items[i], i)
	h.setIndex(h.items[j], j)
}

func (h *iheap[T]) up(i int) {
	for i > 0 {
		parent := (i - 1) / 2
		if !h.less(h.items[i], h.items[parent]) {
			return
		}
		h.swap(i, parent)
		i = parent
	}
}

func (h *iheap[T]) down(i int) bool {
	start, n := i, len(h.items)
	for {
		child := 2*i + 1
		if child >= n {
			break
		}
		if r := child + 1; r < n && h.less(h.items[r], h.items[child]) {
			child = r
		}
		if !h.less(h.items[child], h.items[i]) {
			break
		}
		h.swap(i, child)
		i = child
	}
	return i > start
}
