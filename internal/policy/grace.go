package policy

import "time"

// The reasons a sticky grace takes a decision.
const (
	// GraceReasonArmed is the first arming of a path's grace: there is no
	// deadline to move, the grace starts.
	GraceReasonArmed = "armed"

	// GraceReasonProgress means the player advanced between two releases: the
	// playback is alive, and the deadline moves with it.
	GraceReasonProgress = "progress"

	// GraceReasonNoProgress means the player did not advance: the handle churn
	// must not keep the pump alive, and the deadline stays where it is.
	GraceReasonNoProgress = "no progress"
)

// DecideGraceBounded decides the deadline of a path's sticky grace, bounded by maxForwardStep.
func DecideGraceBounded(now time.Time, prevDeadline time.Time, prevPos int64, hasPrev bool,
	curPos int64, hasCur bool, dur time.Duration, maxForwardStep int64) (deadline time.Time, reArmed bool, reason string) {
	if prevDeadline.IsZero() {
		return now.Add(dur), false, GraceReasonArmed
	}
	if hasCur && curPos > 0 && (!hasPrev || curPos > prevPos) {
		if maxForwardStep > 0 && hasPrev && curPos-prevPos > maxForwardStep {
			return prevDeadline, false, GraceReasonNoProgress
		}
		return now.Add(dur), true, GraceReasonProgress
	}
	return prevDeadline, false, GraceReasonNoProgress
}

// DecideGrace decides the deadline of a path's sticky grace.
func DecideGrace(now time.Time, prevDeadline time.Time, prevPos int64, hasPrev bool,
	curPos int64, hasCur bool, dur time.Duration) (deadline time.Time, reArmed bool, reason string) {
	return DecideGraceBounded(now, prevDeadline, prevPos, hasPrev, curPos, hasCur, dur, 0)
}
