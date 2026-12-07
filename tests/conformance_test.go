package events_test

import (
	"testing"

	"webtyp.com/events"
	"webtyp.com/events/conformance"
	"webtyp.com/events/inprocess"
)

// TestMockConformance holds the reference in-process broker to the same contract
// every events.Broker must meet — the same discipline router/backend/mock proves against
// router/conformance.
func TestMockConformance(t *testing.T) {
	conformance.Run(t, conformance.Factory{
		New: func(t *testing.T) events.Broker { return &inprocess.Broker{} },
	})
}
