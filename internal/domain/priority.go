package domain

// PriorityLevel defines the prioritized classification of job execution urgency.
type PriorityLevel int

const (
	// PriorityLow is for non-time-sensitive batch workloads.
	PriorityLow PriorityLevel = 0

	// PriorityNormal is the standard default priority for typical asynchronous tasks.
	PriorityNormal PriorityLevel = 1

	// PriorityHigh is for latency-sensitive user-facing jobs.
	PriorityHigh PriorityLevel = 2

	// PriorityCritical is for system-critical operations (e.g. security alerts, payments).
	PriorityCritical PriorityLevel = 3
)

// String returns the canonical human-readable priority name.
func (p PriorityLevel) String() string {
	switch p {
	case PriorityCritical:
		return "critical"
	case PriorityHigh:
		return "high"
	case PriorityNormal:
		return "normal"
	default:
		return "low"
	}
}

// AllPriorityLevels returns priority levels sorted from highest to lowest urgency.
func AllPriorityLevels() []PriorityLevel {
	return []PriorityLevel{
		PriorityCritical,
		PriorityHigh,
		PriorityNormal,
		PriorityLow,
	}
}

// ParsePriority converts an integer score into a PriorityLevel tier.
// Priority values:
//   >= 30 -> Critical
//   >= 20 -> High
//   >= 10 -> Normal
//   <  10 -> Low
func ParsePriority(priority int) PriorityLevel {
	switch {
	case priority >= 30:
		return PriorityCritical
	case priority >= 20:
		return PriorityHigh
	case priority >= 10:
		return PriorityNormal
	default:
		return PriorityLow
	}
}
