package main

import (
	"fmt"
	"strconv"
	"strings"
	"time"
)

// For XRANGE: parse start and end IDs
func parseStreamRangeID(id string) (int, int) {
	parts := strings.Split(id, "-")
	ms, _ := strconv.Atoi(parts[0])
	seq := 0
	if len(parts) == 2 && parts[1] != "*" {
		seq, _ = strconv.Atoi(parts[1])
	}
	return ms, seq
}

// For XADD: generate or validate stream IDs (FIXED)
func generateStreamID(streamKey, entryID string) (string, bool, string) {
	var ms, seq int
	
	// Special check for "0-0" first (must be rejected with specific message)
	if entryID == "0-0" {
		return "", false, "0-0"
	}
	
	if entryID == "*" {
		ms = int(time.Now().UnixMilli())
		mu.Lock()
		if _, ok := streamSeq[streamKey]; !ok {
			streamSeq[streamKey] = make(map[int]int)
		}
		lastSeq, exists := streamSeq[streamKey][ms]
		if !exists {
			seq = 0
		} else {
			seq = lastSeq + 1
		}
		streamSeq[streamKey][ms] = seq
		mu.Unlock()
		return fmt.Sprintf("%d-%d", ms, seq), true, ""
	}
	
	// Then check format
	parts := strings.Split(entryID, "-")
	if len(parts) != 2 {
		return "", false, "invalid format"
	}
	
	var err error
	ms, err = strconv.Atoi(parts[0])
	if err != nil {
		return "", false, "invalid ms"
	}
	
	if parts[1] == "*" {
		mu.Lock()
		if _, ok := streamSeq[streamKey]; !ok {
			streamSeq[streamKey] = make(map[int]int)
		}
		lastSeq, exists := streamSeq[streamKey][ms]
		if !exists {
			if ms == 0 {
				seq = 1
			} else {
				seq = 0
			}
		} else {
			seq = lastSeq + 1
		}
		streamSeq[streamKey][ms] = seq
		mu.Unlock()
	} else {
		seq, err = strconv.Atoi(parts[1])
		if err != nil {
			return "", false, "invalid seq"
		}
	}
	
	// Check for 0-0 after parsing (should have been caught earlier, but safe check)
	if ms == 0 && seq == 0 {
		return "", false, "0-0"
	}
	
	return fmt.Sprintf("%d-%d", ms, seq), true, ""
}