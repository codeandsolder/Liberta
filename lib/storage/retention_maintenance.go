package storage

import (
	"errors"
	"math"
	"sync/atomic"
	"time"

	"github.com/VictoriaMetrics/VictoriaMetrics/lib/fs"
)

// expiryTimestamp is the first instant when a row is older than its retention.
// Saturate for timestamps near the representable limit.
func expiryTimestamp(timestamp, retentionMsecs int64) int64 {
	if timestamp >= math.MaxInt64-retentionMsecs {
		return math.MaxInt64
	}
	return timestamp + retentionMsecs + 1
}

func retentionRewriteGrace(retentionMsecs int64) int64 {
	return min(retentionMsecs/4, (24 * time.Hour).Milliseconds())
}

func (ph *partHeader) recordRetentionBlock(bh *blockHeader, retentionMsecs int64) {
	// Amortize partial rewrites: batch at most one quarter of a series'
	// retention (capped at one day) of expired data. A fully expired part
	// is removed earlier, without a rewrite. The hourly maintenance scan adds its
	// own scheduling latency; ordinary merges still trim immediately.
	grace := retentionRewriteGrace(retentionMsecs)
	first := expiryTimestamp(bh.MinTimestamp, retentionMsecs)
	last := expiryTimestamp(bh.MaxTimestamp, retentionMsecs)
	due := expiryTimestamp(first-1, grace)
	if ph.RetentionMergeAt == 0 || due < ph.RetentionMergeAt {
		ph.RetentionMergeAt = due
	}
	ph.RetentionExpireAt = max(ph.RetentionExpireAt, last)
}

type retentionAction uint8

const (
	retentionKeep retentionAction = iota
	retentionRewrite
	retentionDrop
)

func (ph *partHeader) retentionAction(config string, shortestRetention, now int64) retentionAction {
	if config == "" {
		return retentionKeep
	}
	if ph.RetentionFilterConfig == config && ph.RetentionMergeAt != 0 && ph.RetentionExpireAt != 0 {
		if now >= ph.RetentionExpireAt {
			return retentionDrop
		}
		if now >= ph.RetentionMergeAt {
			return retentionRewrite
		}
		return retentionKeep
	}
	// A part produced before expiry metadata was written, or under a
	// different configuration, needs inspection only once it could contain
	// expired samples. Never delete it solely on the basis of an old policy.
	if now >= expiryTimestamp(ph.MinTimestamp, shortestRetention) {
		return retentionRewrite
	}
	return retentionKeep
}

// getRetentionPartForMerge reserves one due file part, preferring fully
// expired parts (which require no output space) and then the oldest due part
// that fits the normal big-merge budget. Already-running ordinary merges
// apply the same retention rules and need no additional rewrite.
func (pt *partition) getRetentionPartForMerge(now int64, maxOutBytes uint64) (*partWrapper, retentionAction, *atomic.Uint64) {
	config := pt.s.retentionFiltersConfig
	if config == "" {
		return nil, retentionKeep, nil
	}
	shortest := pt.s.retentionMsecs
	for _, rf := range pt.s.retentionFilters {
		shortest = min(shortest, rf.retentionMsecs)
	}
	pt.partsLock.Lock()
	defer pt.partsLock.Unlock()

	var chosen *partWrapper
	chosenAction := retentionKeep
	for _, group := range []struct {
		parts   []*partWrapper
		deleted *atomic.Uint64
	}{{pt.smallParts, &pt.smallRowsDeleted}, {pt.bigParts, &pt.bigRowsDeleted}} {
		for _, pw := range group.parts {
			if pw.isInMerge {
				continue
			}
			ph := &pw.p.ph
			action := ph.retentionAction(config, shortest, now)
			if action == retentionDrop {
				pw.isInMerge = true
				return pw, action, group.deleted
			}
			if action != retentionRewrite || pw.p.size > maxOutBytes {
				continue
			}
			if chosen == nil || ph.MinTimestamp < chosen.p.ph.MinTimestamp {
				chosen = pw
				chosenAction = action
			}
		}
	}
	if chosen != nil {
		chosen.isInMerge = true
	}
	return chosen, chosenAction, nil
}

// mergeExpiredRetentionParts processes one immutable part at a time, using
// the ordinary merge concurrency limiter and available-space budget. It does
// not need the partition to become idle, and fully expired parts can be
// reclaimed even in read-only mode.
func (pt *partition) mergeExpiredRetentionParts(now int64, stopCh <-chan struct{}) error {
	if pt.s.retentionFiltersConfig == "" {
		return nil
	}
	defer pt.isRetentionScheduled.Store(false)
	for {
		select {
		case <-stopCh:
			return nil
		case bigPartsConcurrencyCh <- struct{}{}:
		}

		// Respect the storage safety floor and the existing four-worker
		// output budget. Recheck after each part rather than reserving space
		// for an entire monthly partition.
		free := fs.MustGetFreeSpace(pt.bigPartsPath)
		var maxOutBytes uint64
		if free > freeDiskSpaceLimitBytes {
			maxOutBytes = min((free-freeDiskSpaceLimitBytes)/4, pt.getMaxBigPartSize())
		}
		pw, action, deleted := pt.getRetentionPartForMerge(now, maxOutBytes)
		if pw == nil {
			<-bigPartsConcurrencyCh
			return nil
		}
		pt.isRetentionScheduled.Store(true)
		pws := []*partWrapper{pw}
		var err error
		if action == retentionDrop {
			// Use the normal atomic publication/removal protocol. Do not
			// depend on spare disk space for a pointless empty output part.
			deleted.Add(pw.p.ph.RowsCount)
			pt.swapSrcWithDstParts(pws, nil, partSmall)
		} else {
			err = pt.mergeParts(pws, stopCh, true, true, now)
		}
		<-bigPartsConcurrencyCh
		if err != nil {
			if errors.Is(err, errForciblyStopped) {
				return nil
			}
			return err
		}
	}
}
