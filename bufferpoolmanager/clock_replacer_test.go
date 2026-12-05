package bufferpoolmanager

import (
	"testing"

	"github.com/stretchr/testify/suite"
)

type ClockReplacerTestSuite struct {
	suite.Suite
	replacer *ClockReplacer
}

func (cs *ClockReplacerTestSuite) SetupTest() {
	cs.replacer = NewClockReplacer()
}

func (cs *ClockReplacerTestSuite) TestClockReplacerInsertAndSize() {
	var _ Replacer = cs.replacer

	cs.replacer.insert(1)
	cs.replacer.insert(2)
	cs.replacer.insert(3)
	// Inserting an existing frame should not duplicate it.
	cs.replacer.insert(2)

	cs.Assert().Equal(3, cs.replacer.size())
}

func (cs *ClockReplacerTestSuite) TestClockReplacerVictimSecondChance() {
	cs.Assert().Equal(FrameID(-1), cs.replacer.victim())

	cs.replacer.insert(1)
	cs.replacer.insert(2)
	cs.replacer.insert(3)

	// First sweep clears refBits for 1, 2, 3, then evicts 1.
	cs.Assert().Equal(FrameID(1), cs.replacer.victim())
	cs.Assert().Equal(2, cs.replacer.size())

	// Re-insert 2 to refresh its reference bit; 3 should be evicted next.
	cs.replacer.insert(2)
	cs.Assert().Equal(FrameID(3), cs.replacer.victim())
	cs.Assert().Equal(FrameID(2), cs.replacer.victim())
	cs.Assert().Equal(0, cs.replacer.size())
}

func (cs *ClockReplacerTestSuite) TestClockReplacerRemove() {
	cs.replacer.insert(1)
	cs.replacer.insert(2)
	cs.replacer.insert(3)

	cs.replacer.remove(2)
	cs.replacer.remove(99) // removing absent frame is a no-op
	cs.Assert().Equal(2, cs.replacer.size())

	cs.Assert().Equal(FrameID(1), cs.replacer.victim())
	cs.Assert().Equal(FrameID(3), cs.replacer.victim())
	cs.Assert().Equal(0, cs.replacer.size())
}

func TestClockReplacer(t *testing.T) {
	suite.Run(t, new(ClockReplacerTestSuite))
}
