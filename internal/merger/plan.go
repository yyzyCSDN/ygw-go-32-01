package merger

// Plan is a merge decision produced before execution.
type Plan struct {
	Sources   int
	OutGen    int64
	Estimated int64
}

// ShouldRun reports whether a merge cycle is worth starting.
func ShouldRun(visible int, threshold int) bool {
	return visible >= threshold
}

// BuildPlan creates a merge plan for the current visible segment count.
func BuildPlan(visible int, outGen int64) Plan {
	return Plan{Sources: visible, OutGen: outGen, Estimated: int64(visible) * 1024}
}
