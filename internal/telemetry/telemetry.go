package telemetry

import (
	"time"

	"strata/pkg/logging"
)

// SwarmObserver — minimal swarm contract TTFF-track (*swarm.Engine).
type SwarmObserver interface {
	ActivePeers(hash string) int
	NotifyReachability(hash string, reachable bool)
}

type Options struct {
	Swarm                 SwarmObserver   // optional (might be nil)
	TailSize              int64           // tail zone; if <= 0, used DefaultTailSize (16 MiB)
	Logger                *logging.Logger // if nil, used logging.New("TTFF")
	VerdictFloor          time.Duration   // optional; if <= 0, used defaultSessionVerdictFloor (25s)
	ProbeVerdictFloor     time.Duration   // optional; if <= 0, used defaultProbeVerdictFloor (8s)
	ProbeFailureThreshold int             // optional; if <= 0, used defaultProbeFailureThreshold (3)
}

const DefaultTailSize int64 = 16 * 1024 * 1024

type Telemetry struct {
	TTFF      *TTFFTracker
	Profiling *ReadProfiler
}

func New(opts Options) *Telemetry {
	return &Telemetry{
		TTFF:      NewTTFFTracker(opts),
		Profiling: NewReadProfiler(),
	}
}

func (t *Telemetry) Tracker() *TTFFTracker {
	if t == nil {
		return nil
	}
	return t.TTFF
}

func (t *Telemetry) Profiler() *ReadProfiler {
	if t == nil {
		return nil
	}
	return t.Profiling
}
