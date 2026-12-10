package logstorage

import (
	"github.com/VictoriaMetrics/VictoriaLogs/lib/prefixfilter"
)

// filterNoMatch matches zero logs
type filterNoMatch struct {
}

func newFilterNoMatch() *filterNoMatch {
	return &noMatchFilter
}

var noMatchFilter filterNoMatch

func (fn *filterNoMatch) String() string {
	return "!*"
}

func (fn *filterNoMatch) updateNeededFields(_ *prefixfilter.Filter) {
	// nothing to do
}

func (fn *filterNoMatch) matchRow(fields []Field) bool {
	return false
}

func (fn *filterNoMatch) applyToBlockResult(_ *blockResult, bm *bitmap) {
	bm.resetBits()
}

func (fn *filterNoMatch) applyToBlockSearch(_ *blockSearch, bm *bitmap) {
	bm.resetBits()
}
