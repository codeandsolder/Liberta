//go:build synctest

package storage

import (
	"testing"
	"testing/synctest"
	"time"
)

func TestRetentionWatcherActiveAndHistoricalPartitions(t *testing.T) {
	path := t.TempDir()
	synctest.Test(t, func(t *testing.T) {
		// On the last evening of January, so that the same settled data
		// passes from the active month to a historical month.
		time.Sleep(30*24*time.Hour + 20*time.Hour)
		short := 4 * time.Hour
		rf, err := NewRetentionFilter("{tier=\"short\"}", short)
		if err != nil {
			t.Fatal(err)
		}
		opts := OpenOptions{
			Retention:        30 * 24 * time.Hour,
			RetentionFilters: []RetentionFilter{rf},
		}
		s := MustOpenStorage(path, opts)
		now := time.Now()
		metric := func(tier string) []byte {
			mn := MetricName{MetricGroup: []byte("retention_watcher"), Tags: []Tag{{Key: []byte("tier"), Value: []byte(tier)}}}
			return mn.marshalRaw(nil)
		}
		// The first row expires while its partition is still active; the
		// second after rollover, without a change to the retention policy.
		s.AddRows([]MetricRow{
			{MetricNameRaw: metric("short"), Timestamp: now.Add(-short + time.Minute).UnixMilli(), Value: 1},
			{MetricNameRaw: metric("short"), Timestamp: now.UnixMilli(), Value: 2},
			{MetricNameRaw: metric("long"), Timestamp: now.UnixMilli(), Value: 3},
		}, defaultPrecisionBits)
		s.DebugFlush()
		s.MustClose()
		// Reopen with a distinct clock-derived merge ID, just as on real restart.
		time.Sleep(time.Millisecond)
		s = MustOpenStorage(path, opts)
		defer s.MustClose()

		time.Sleep(3 * time.Hour)
		synctest.Wait()
		var active Metrics
		s.UpdateMetrics(&active)
		if got := active.TableMetrics.TotalRowsCount(); got != 2 {
			t.Fatalf("active monthly partition retention: got %d rows, want 2", got)
		}

		// New data in February keeps the store active. The January
		// immutable parts still need maintenance even when no new rows
		// arrive in that partition.
		time.Sleep(2 * time.Hour)
		s.AddRows([]MetricRow{
			{MetricNameRaw: metric("short"), Timestamp: time.Now().UnixMilli(), Value: 4},
			{MetricNameRaw: metric("long"), Timestamp: time.Now().UnixMilli(), Value: 5},
		}, defaultPrecisionBits)
		s.DebugFlush()
		time.Sleep(7 * time.Hour)
		synctest.Wait()
		var m Metrics
		s.UpdateMetrics(&m)
		if got := m.TableMetrics.TotalRowsCount(); got != 2 {
			t.Fatalf("periodic maintenance must reclaim expired short-tier data on both sides of month rollover: got %d rows, want 2", got)
		}
	})
}
