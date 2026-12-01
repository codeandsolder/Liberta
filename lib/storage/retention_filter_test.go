package storage

import (
	"testing"
	"time"

	"github.com/VictoriaMetrics/VictoriaMetrics/lib/prompb"
)

func TestRetentionFilterMatch(t *testing.T) {
	rf, err := NewRetentionFilter(`cpu_usage{env=~"dev|staging",host!="skip"}`, 48*time.Hour)
	if err != nil {
		t.Fatalf("cannot create retention filter: %s", err)
	}
	f := func(labels []prompb.Label, want bool) {
		t.Helper()
		if got := rf.matches(labels); got != want {
			t.Fatalf("unexpected match result for %v: got %v; want %v", labels, got, want)
		}
	}
	f([]prompb.Label{{Name: "__name__", Value: "cpu_usage"}, {Name: "env", Value: "dev"}, {Name: "host", Value: "a"}}, true)
	f([]prompb.Label{{Name: "__name__", Value: "cpu_usage"}, {Name: "env", Value: "prod"}, {Name: "host", Value: "a"}}, false)
	f([]prompb.Label{{Name: "__name__", Value: "cpu_usage"}, {Name: "env", Value: "staging"}, {Name: "host", Value: "skip"}}, false)
}

func TestStorageRetentionFilter(t *testing.T) {
	rfBroad, err := NewRetentionFilter(`{tier=~"short|long"}`, 10*24*time.Hour)
	if err != nil {
		t.Fatalf("cannot create broad retention filter: %s", err)
	}
	rfShort, err := NewRetentionFilter(`{tier="short"}`, 48*time.Hour)
	if err != nil {
		t.Fatalf("cannot create short retention filter: %s", err)
	}
	s := MustOpenStorage(t.TempDir(), OpenOptions{
		Retention:        30 * 24 * time.Hour,
		RetentionFilters: []RetentionFilter{rfBroad, rfShort},
	})
	defer s.MustClose()

	now := time.Now()
	metricNameRaw := func(tier string) []byte {
		var mn MetricName
		mn.MetricGroup = []byte("temperature_celsius")
		mn.Tags = []Tag{{Key: []byte("tier"), Value: []byte(tier)}}
		return mn.marshalRaw(nil)
	}
	rows := []MetricRow{
		{MetricNameRaw: metricNameRaw("short"), Timestamp: now.Add(-5 * 24 * time.Hour).UnixMilli(), Value: 10},
		{MetricNameRaw: metricNameRaw("short"), Timestamp: now.Add(-time.Hour).UnixMilli(), Value: 11},
		{MetricNameRaw: metricNameRaw("long"), Timestamp: now.Add(-5 * 24 * time.Hour).UnixMilli(), Value: 20},
		{MetricNameRaw: metricNameRaw("long"), Timestamp: now.Add(-time.Hour).UnixMilli(), Value: 21},
	}
	s.AddRows(rows, defaultPrecisionBits)
	s.DebugFlush()
	if err := s.ForceMergePartitions(""); err != nil {
		t.Fatalf("cannot force merge partitions: %s", err)
	}

	var m Metrics
	s.UpdateMetrics(&m)
	if got := m.TableMetrics.TotalRowsCount(); got != 3 {
		t.Fatalf("unexpected row count after retention-filter merge: got %d; want 3", got)
	}
}

func TestRetentionPartSchedule(t *testing.T) {
	short := (48 * time.Hour).Milliseconds()
	long := (400 * 24 * time.Hour).Milliseconds()
	now := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC).UnixMilli()
	var ph partHeader
	ph.Reset()
	ph.RetentionFilterConfig = "policy"
	ph.MinTimestamp = now - (20 * 24 * time.Hour).Milliseconds()
	ph.recordRetentionBlock(&blockHeader{MinTimestamp: now, MaxTimestamp: now + time.Hour.Milliseconds()}, short)
	ph.recordRetentionBlock(&blockHeader{MinTimestamp: now - (20 * 24 * time.Hour).Milliseconds(), MaxTimestamp: now}, long)
	due := now + short + short/4 + 1
	expire := now + long + 1
	if ph.RetentionMergeAt != due || ph.RetentionExpireAt != expire {
		t.Fatalf("unexpected schedule: got (%d,%d), want (%d,%d)", ph.RetentionMergeAt, ph.RetentionExpireAt, due, expire)
	}
	for _, tc := range []struct {
		config string
		at     int64
		want   retentionAction
	}{
		{"policy", due - 1, retentionKeep},
		{"policy", due, retentionRewrite},
		{"policy", expire - 1, retentionRewrite},
		{"policy", expire, retentionDrop},
		{"changed", expire, retentionRewrite},
		{"", expire, retentionKeep},
	} {
		if got := ph.retentionAction(tc.config, short, tc.at); got != tc.want {
			t.Fatalf("unexpected action for %q at %d: got %d want %d", tc.config, tc.at, got, tc.want)
		}
	}
	ph.Reset()
	ph.MinTimestamp = now
	if ph.retentionAction("policy", short, now+short) != retentionKeep ||
		ph.retentionAction("policy", short, now+short+1) != retentionRewrite {
		t.Fatal("unknown metadata must be inspected only after possible expiry")
	}
}

func TestRetentionPartScheduleSurvivesReopen(t *testing.T) {
	short := 48 * time.Hour
	rf, err := NewRetentionFilter("{tier=\"short\"}", short)
	if err != nil {
		t.Fatal(err)
	}
	path := t.TempDir()
	opts := OpenOptions{
		Retention:        400 * 24 * time.Hour,
		RetentionFilters: []RetentionFilter{rf},
	}
	s := MustOpenStorage(path, opts)
	// Pick a timestamp in this month even on the first day.
	now := time.Now().UnixMilli()
	metric := func(tier string) []byte {
		mn := MetricName{MetricGroup: []byte("retention_test"), Tags: []Tag{{Key: []byte("tier"), Value: []byte(tier)}}}
		return mn.marshalRaw(nil)
	}
	rows := []MetricRow{
		{MetricNameRaw: metric("short"), Timestamp: now, Value: 1},
		{MetricNameRaw: metric("long"), Timestamp: now, Value: 2},
	}
	s.AddRows(rows, defaultPrecisionBits)
	s.DebugFlush()
	// Closing flushes the file parts and makes the persisted schedule
	// independent of background merge timing.
	s.MustClose()
	s = MustOpenStorage(path, opts)
	defer s.MustClose()
	ptw := s.tb.MustGetPartition(now)
	defer s.tb.PutPartition(ptw)
	pt := ptw.pt
	pws := pt.GetParts(nil, false)
	if len(pws) == 0 {
		t.Fatal("expected settled file parts")
	}
	for _, pw := range pws {
		if pw.p.ph.RetentionFilterConfig != s.retentionFiltersConfig || pw.p.ph.RetentionMergeAt == 0 {
			t.Errorf("missing persisted retention schedule: %+v", pw.p.ph)
		}
	}
	pt.PutParts(pws)
	// Simulate elapsed time without waiting days or relying on incidental
	// ordinary merges. The partition is still the active month.
	at := now + (short + short/4).Milliseconds() + 1
	if err := pt.mergeExpiredRetentionParts(at, pt.stopCh); err != nil {
		t.Fatal(err)
	}
	pws = pt.GetParts(nil, false)
	var count uint64
	for _, pw := range pws {
		count += pw.p.ph.RowsCount
		if pw.p.ph.RetentionMergeAt <= at {
			t.Errorf("rewrite should publish a later schedule, got %+v", pw.p.ph)
		}
	}
	pt.PutParts(pws)
	if count != 1 {
		t.Fatalf("expired short tier must be reclaimed while long tier survives: got %d rows", count)
	}
	// Repeating maintenance at the same instant must leave the survivor alone.
	pws = pt.GetParts(nil, false)
	firstPath := pws[0].p.path
	pt.PutParts(pws)
	if err := pt.mergeExpiredRetentionParts(at, pt.stopCh); err != nil {
		t.Fatal(err)
	}
	pws = pt.GetParts(nil, false)
	defer pt.PutParts(pws)
	if len(pws) != 1 || pws[0].p.path != firstPath {
		t.Fatal("unaffected long tier was unnecessarily rewritten")
	}
}

func TestRetentionPartSelectionWithNoScratchSpace(t *testing.T) {
	now := time.Now().UnixMilli()
	config := "current"
	makePart := func(policy string, mergeAt, expireAt int64, size uint64) *partWrapper {
		return &partWrapper{p: &part{
			size: size,
			ph: partHeader{
				MinTimestamp:          now - 1000,
				RetentionFilterConfig: policy,
				RetentionMergeAt:      mergeAt,
				RetentionExpireAt:     expireAt,
			},
		}}
	}
	mixed := makePart(config, now-1, now+1, 1000)
	expired := makePart(config, now-10, now-1, 2000)
	changed := makePart("old", now-10, now-1, 1000)
	pt := &partition{
		s:          &Storage{retentionFiltersConfig: config, retentionMsecs: 100},
		smallParts: []*partWrapper{mixed, changed},
		bigParts:   []*partWrapper{expired},
	}
	got, action, deleted := pt.getRetentionPartForMerge(now, 0)
	if got != expired || action != retentionDrop || deleted != &pt.bigRowsDeleted || !expired.isInMerge {
		t.Fatal("only proven fully expired parts may be reclaimed without scratch space")
	}
	got, action, _ = pt.getRetentionPartForMerge(now, 0)
	if got != nil || action != retentionKeep {
		t.Fatal("partial or untrusted parts require rewrite budget")
	}
	got, action, _ = pt.getRetentionPartForMerge(now, 1000)
	if got != mixed || action != retentionRewrite || !mixed.isInMerge {
		t.Fatal("due mixed part must reserve a bounded rewrite")
	}
	got, action, _ = pt.getRetentionPartForMerge(now, 1000)
	if got != changed || action != retentionRewrite || !changed.isInMerge {
		t.Fatal("stale policy metadata must never authorize direct deletion")
	}
}
