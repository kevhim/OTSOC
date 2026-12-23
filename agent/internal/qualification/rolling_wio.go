package qualification

import (
	"math"
)

// RollingWIOSample represents one telemetry point for time-weighted rolling write-I/O computation.
type RollingWIOSample struct {
	ElapsedSec        float64
	TimestampUTC      string
	CumWriteBytes     *uint64
	IntervalRateBPS   float64
	IntervalRateValid bool
}

// RollingWIOResult holds the authoritative time-weighted 60-second rolling write-I/O metrics.
type RollingWIOResult struct {
	MaxBytesPerSec      float64 `json:"max_bytes_per_sec"`
	MaxKBPerSecSI       float64 `json:"max_kb_per_sec_si"`
	MaxKiBPerSec        float64 `json:"max_kib_per_sec"`
	WindowValid         bool    `json:"window_valid"`
	WindowStartSec      float64 `json:"window_start_sec"`
	WindowEndSec        float64 `json:"window_end_sec"`
	WindowStartUTC      string  `json:"window_start_utc,omitempty"`
	WindowEndUTC        string  `json:"window_end_utc,omitempty"`
	WindowDurationSec   float64 `json:"window_duration_sec"`
	WindowBytesDelta    uint64  `json:"window_bytes_delta"`
	TotalBytesWritten   uint64  `json:"total_bytes_written"`
	CounterResets       int     `json:"counter_resets"`
	DuplicateTimestamps int     `json:"duplicate_timestamps"`
	InvalidSamples      int     `json:"invalid_samples"`
}

// ComputeMax60sRollingWriteIO computes the maximum rolling write rate strictly as
// bytes_written_within_window / actual_window_duration_seconds over windows of length >= windowSec-1.0s
// (default 60s). Partial initial runs shorter than windowSec-1.0s leave WindowValid=false.
func ComputeMax60sRollingWriteIO(samples []RollingWIOSample, windowSec float64) RollingWIOResult {
	if windowSec <= 0 {
		windowSec = 60.0
	}
	var out RollingWIOResult
	if len(samples) == 0 {
		return out
	}

	type normPt struct {
		t     float64
		ts    string
		bytes uint64
	}
	pts := make([]normPt, 0, len(samples))

	var cumBytes uint64
	var haveRawBase bool
	var prevRaw uint64
	var prevT float64
	havePrevT := false

	for _, s := range samples {
		if math.IsNaN(s.ElapsedSec) || math.IsInf(s.ElapsedSec, 0) || s.ElapsedSec < 0 {
			out.InvalidSamples++
			continue
		}
		if havePrevT && s.ElapsedSec <= prevT {
			out.DuplicateTimestamps++
			continue
		}
		dt := 0.0
		if havePrevT {
			dt = s.ElapsedSec - prevT
		}

		if s.CumWriteBytes != nil {
			raw := *s.CumWriteBytes
			if !haveRawBase {
				haveRawBase = true
				prevRaw = raw
			} else if raw < prevRaw {
				// Counter reset: do not wrap uint64; advance baseline cleanly.
				out.CounterResets++
				prevRaw = raw
			} else {
				cumBytes += raw - prevRaw
				prevRaw = raw
			}
		} else if havePrevT {
			if s.IntervalRateValid && dt > 0 && !math.IsNaN(s.IntervalRateBPS) && !math.IsInf(s.IntervalRateBPS, 0) && s.IntervalRateBPS >= 0 {
				cumBytes += uint64(math.Round(s.IntervalRateBPS * dt))
			} else {
				out.InvalidSamples++
			}
		}

		pts = append(pts, normPt{t: s.ElapsedSec, ts: s.TimestampUTC, bytes: cumBytes})
		prevT = s.ElapsedSec
		havePrevT = true
	}

	out.TotalBytesWritten = cumBytes
	if len(pts) < 2 {
		return out
	}

	minValidSpan := windowSec - 0.1
	if minValidSpan < windowSec*0.99 {
		minValidSpan = windowSec * 0.99
	}
	advanceThreshold := windowSec - 0.05
	if advanceThreshold < minValidSpan {
		advanceThreshold = minValidSpan
	}

	j := 0
	for i := 1; i < len(pts); i++ {
		for j+1 < i && (pts[i].t-pts[j+1].t) >= advanceThreshold {
			j++
		}
		span := pts[i].t - pts[j].t
		if span < minValidSpan || span <= 0 {
			continue
		}
		delta := pts[i].bytes - pts[j].bytes
		rate := float64(delta) / span
		if !out.WindowValid || rate > out.MaxBytesPerSec {
			out.WindowValid = true
			out.MaxBytesPerSec = rate
			out.MaxKBPerSecSI = rate / 1000.0
			out.MaxKiBPerSec = rate / 1024.0
			out.WindowStartSec = pts[j].t
			out.WindowEndSec = pts[i].t
			out.WindowStartUTC = pts[j].ts
			out.WindowEndUTC = pts[i].ts
			out.WindowDurationSec = span
			out.WindowBytesDelta = delta
		}
	}
	return out
}
