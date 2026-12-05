package bufferpoolmanager

import "sync"

// ClockReplacer implements the CLOCK (second-chance) page replacement policy.
type ClockReplacer struct {
	mutex  *sync.Mutex
	frames []FrameID
	refBit map[FrameID]bool
	hand   int
}

// NewClockReplacer creates a new ClockReplacer.
func NewClockReplacer() *ClockReplacer {
	return &ClockReplacer{
		mutex:  &sync.Mutex{},
		frames: make([]FrameID, 0),
		refBit: make(map[FrameID]bool),
		hand:   0,
	}
}

// victim selects a frame to evict using the CLOCK second-chance algorithm.
// Returns FrameID(-1) if there are no evictable frames.
func (r *ClockReplacer) victim() FrameID {
	r.mutex.Lock()
	defer r.mutex.Unlock()

	if len(r.frames) == 0 {
		return FrameID(-1)
	}

	for {
		if r.hand >= len(r.frames) {
			r.hand = 0
		}
		frame := r.frames[r.hand]
		if r.refBit[frame] {
			r.refBit[frame] = false
			r.hand = (r.hand + 1) % len(r.frames)
			continue
		}

		// Evict this frame; hand naturally points to the next element after removal.
		r.frames = append(r.frames[:r.hand], r.frames[r.hand+1:]...)
		delete(r.refBit, frame)
		if len(r.frames) == 0 || r.hand >= len(r.frames) {
			r.hand = 0
		}
		return frame
	}
}

// insert adds a frame to the replacer as a candidate for eviction, or sets its reference bit if already present.
func (r *ClockReplacer) insert(frameId FrameID) {
	r.mutex.Lock()
	defer r.mutex.Unlock()

	if _, exists := r.refBit[frameId]; exists {
		r.refBit[frameId] = true
		return
	}
	r.frames = append(r.frames, frameId)
	r.refBit[frameId] = true
}

// remove eliminates a frame from the replacer, typically when it is pinned.
func (r *ClockReplacer) remove(frameId FrameID) {
	r.mutex.Lock()
	defer r.mutex.Unlock()

	if _, exists := r.refBit[frameId]; !exists {
		return
	}
	for i, f := range r.frames {
		if f == frameId {
			r.frames = append(r.frames[:i], r.frames[i+1:]...)
			if i < r.hand {
				r.hand--
			}
			if len(r.frames) == 0 || r.hand >= len(r.frames) {
				r.hand = 0
			}
			break
		}
	}
	delete(r.refBit, frameId)
}

// size returns the current number of frames managed by the replacer.
func (r *ClockReplacer) size() int {
	r.mutex.Lock()
	defer r.mutex.Unlock()

	return len(r.frames)
}
