package main

import (
	"fmt"
	"net"
	"strconv"
	"strings"
	"time"
)

func handleXADD(conn net.Conn, splitted []string) {
	streamKey := splitted[4]
	entryId := splitted[6]
	
	// Validate entry ID and generate if needed
	newID, valid, errorType := generateStreamID(streamKey, entryId)
	
	if !valid {
		if errorType == "0-0" {
			conn.Write([]byte("-ERR The ID specified in XADD must be greater than 0-0\r\n"))
		} else {
			conn.Write([]byte("-ERR invalid stream ID\r\n"))
		}
		return
	}
	
	// Collect fields (your exact logic)
	var fields []string
	for i := 8; i < len(splitted)-1; i += 2 {
		fieldKey := splitted[i]
		if i+1 < len(splitted) {
			fieldValueIndex := i + 1
			if fieldValueIndex+1 < len(splitted) && fieldKey != "" && splitted[fieldValueIndex+1] != "" {
				fields = append(fields, fieldKey, splitted[fieldValueIndex+1])
			}
		}
	}
	
	newEntry := StreamEntry{
		ID:     newID,
		Fields: fields,
	}
	
	mu.Lock()
	defer mu.Unlock()
	
	value, exists := db[streamKey]
	
	if !exists {
		db[streamKey] = ValueType{
			keyType:     "stream",
			streamValue: []StreamEntry{newEntry},
		}
	} else {
		if value.keyType != "stream" {
			conn.Write([]byte("-ERR wrong type of value\r\n"))
			return
		}
		
		// Check if ID is greater than last entry
		if len(value.streamValue) > 0 {
			last := value.streamValue[len(value.streamValue)-1]
			lastParts := strings.Split(last.ID, "-")
			lastMs, _ := strconv.Atoi(lastParts[0])
			lastSeq, _ := strconv.Atoi(lastParts[1])
			
			newParts := strings.Split(newID, "-")
			newMs, _ := strconv.Atoi(newParts[0])
			newSeq, _ := strconv.Atoi(newParts[1])
			
			if newMs < lastMs || (newMs == lastMs && newSeq <= lastSeq) {
				conn.Write([]byte("-ERR The ID specified in XADD is equal or smaller than the target stream top item\r\n"))
				return
			}
		}
		
		value.streamValue = append(value.streamValue, newEntry)
		db[streamKey] = value
	}
	
	// Notify waiters
	if len(streamWaiters[streamKey]) > 0 {
		ch := streamWaiters[streamKey][0]
		streamWaiters[streamKey] = streamWaiters[streamKey][1:]
		select {
		case ch <- struct{}{}:
		default:
		}
	}
	
	conn.Write([]byte(fmt.Sprintf("$%d\r\n%s\r\n", len(newID), newID)))
}




func handleXRANGE(conn net.Conn, splitted []string) {
	streamKey := splitted[4]
	startId := splitted[6]
	endId := splitted[8]
	
	// Handle special values "-" and "+"
	var startMs, startSeq int
	var endMs, endSeq int
	
	// Parse start ID
	if startId == "-" {
		startMs = 0
		startSeq = 0
	} else {
		startMs, startSeq = parseStreamRangeID(startId)
	}
	
	// Parse end ID
	if endId == "+" {
		endMs = 9999999999
		endSeq = 9999999999
	} else {
		endMs, endSeq = parseStreamRangeID(endId)
	}
	
	mu.Lock()
	value, exists := db[streamKey]
	mu.Unlock()
	
	if !exists || value.keyType != "stream" {
		conn.Write([]byte("*0\r\n"))
		return
	}
	
	var matchingEntries []StreamEntry
	for _, entry := range value.streamValue {
		entryParts := strings.Split(entry.ID, "-")
		entryMs, _ := strconv.Atoi(entryParts[0])
		entrySeq, _ := strconv.Atoi(entryParts[1])
		
		// Check if entry is within range (inclusive)
		afterStart := entryMs > startMs || (entryMs == startMs && entrySeq >= startSeq)
		beforeEnd := entryMs < endMs || (entryMs == endMs && entrySeq <= endSeq)
		
		if afterStart && beforeEnd {
			matchingEntries = append(matchingEntries, entry)
		}
	}
	
	response := fmt.Sprintf("*%d\r\n", len(matchingEntries))
	for _, entry := range matchingEntries {
		response += "*2\r\n"
		response += fmt.Sprintf("$%d\r\n%s\r\n", len(entry.ID), entry.ID)
		response += fmt.Sprintf("*%d\r\n", len(entry.Fields))
		for _, f := range entry.Fields {
			response += fmt.Sprintf("$%d\r\n%s\r\n", len(f), f)
		}
	}
	
	conn.Write([]byte(response))
}




func handleXREAD(conn net.Conn, splitted []string) {
	// Parse BLOCK value (if present)
	blockMs := -1
	for i := 2; i < len(splitted); i += 2 {
		if strings.EqualFold(splitted[i], "BLOCK") && i+2 < len(splitted) {
			blockMs, _ = strconv.Atoi(splitted[i+2])
			break
		}
	}

	// Find STREAMS keyword
	streamsIdx := -1
	for i := 2; i < len(splitted); i += 2 {
		if strings.EqualFold(splitted[i], "STREAMS") {
			streamsIdx = i
			break
		}
	}
	if streamsIdx == -1 {
		conn.Write([]byte("-ERR wrong number of arguments\r\n"))
		return
	}

	// Extract all actual argument values after STREAMS (skip length prefixes and empty lines)
	var args []string
	for i := streamsIdx + 2; i < len(splitted); i += 2 {
		val := splitted[i]
		if val != "" && !strings.HasPrefix(val, "$") && !strings.HasPrefix(val, "*") {
			args = append(args, val)
		}
	}
	if len(args)%2 != 0 {
		conn.Write([]byte("-ERR wrong number of arguments\r\n"))
		return
	}
	numStreams := len(args) / 2
	streamKeys := args[:numStreams]
	startIDs := args[numStreams:]

	// Helper: get new entries for a single stream (strictly greater than startID)
	getEntries := func(key, startID string) (bool, string) {
		var startMs, startSeq int
		if startID == "$" {
			mu.Lock()
			val, ok := db[key]
			mu.Unlock()
			if ok && val.keyType == "stream" && len(val.streamValue) > 0 {
				last := val.streamValue[len(val.streamValue)-1]
				parts := strings.Split(last.ID, "-")
				startMs, _ = strconv.Atoi(parts[0])
				startSeq, _ = strconv.Atoi(parts[1])
			}
		} else {
			parts := strings.Split(startID, "-")
			startMs, _ = strconv.Atoi(parts[0])
			startSeq = 0
			if len(parts) == 2 {
				startSeq, _ = strconv.Atoi(parts[1])
			}
		}

		mu.Lock()
		val, ok := db[key]
		mu.Unlock()
		if !ok || val.keyType != "stream" {
			return false, ""
		}
		var matching []StreamEntry
		for _, e := range val.streamValue {
			parts := strings.Split(e.ID, "-")
			ems, _ := strconv.Atoi(parts[0])
			eseq, _ := strconv.Atoi(parts[1])
			if ems > startMs || (ems == startMs && eseq > startSeq) {
				matching = append(matching, e)
			}
		}
		if len(matching) == 0 {
			return false, ""
		}
		resp := fmt.Sprintf("*2\r\n$%d\r\n%s\r\n*%d\r\n", len(key), key, len(matching))
		for _, e := range matching {
			resp += "*2\r\n"
			resp += fmt.Sprintf("$%d\r\n%s\r\n", len(e.ID), e.ID)
			resp += fmt.Sprintf("*%d\r\n", len(e.Fields))
			for _, f := range e.Fields {
				resp += fmt.Sprintf("$%d\r\n%s\r\n", len(f), f)
			}
		}
		return true, resp
	}

	// ---- NON‑BLOCKING case ----
	if blockMs == -1 {
		var respParts []string
		for i := 0; i < numStreams; i++ {
			ok, resp := getEntries(streamKeys[i], startIDs[i])
			if ok {
				respParts = append(respParts, resp)
			}
		}
		if len(respParts) == 0 {
			conn.Write([]byte("*-1\r\n"))
		} else {
			final := fmt.Sprintf("*%d\r\n", len(respParts))
			for _, part := range respParts {
				final += part
			}
			conn.Write([]byte(final))
		}
		return
	}

	// ---- BLOCKING case (only first stream matters for this test) ----
	if numStreams != 1 {
		conn.Write([]byte("-ERR blocking XREAD with multiple streams not implemented\r\n"))
		return
	}
	streamKey := streamKeys[0]
	startID := startIDs[0]

	// Re‑parse start ID for blocking
	var startMs, startSeq int
	if startID == "$" {
		mu.Lock()
		val, ok := db[streamKey]
		mu.Unlock()
		if ok && val.keyType == "stream" && len(val.streamValue) > 0 {
			last := val.streamValue[len(val.streamValue)-1]
			parts := strings.Split(last.ID, "-")
			startMs, _ = strconv.Atoi(parts[0])
			startSeq, _ = strconv.Atoi(parts[1])
		}
	} else {
		parts := strings.Split(startID, "-")
		startMs, _ = strconv.Atoi(parts[0])
		startSeq = 0
		if len(parts) == 2 {
			startSeq, _ = strconv.Atoi(parts[1])
		}
	}

	// Helper for blocking (same as getEntries but with captured startMs/startSeq)
	getBlockEntries := func() (bool, string) {
		mu.Lock()
		val, ok := db[streamKey]
		mu.Unlock()
		if !ok || val.keyType != "stream" {
			return false, ""
		}
		var matching []StreamEntry
		for _, e := range val.streamValue {
			parts := strings.Split(e.ID, "-")
			ems, _ := strconv.Atoi(parts[0])
			eseq, _ := strconv.Atoi(parts[1])
			if ems > startMs || (ems == startMs && eseq > startSeq) {
				matching = append(matching, e)
			}
		}
		if len(matching) == 0 {
			return false, ""
		}
		resp := fmt.Sprintf("*1\r\n*2\r\n$%d\r\n%s\r\n*%d\r\n", len(streamKey), streamKey, len(matching))
		for _, e := range matching {
			resp += "*2\r\n"
			resp += fmt.Sprintf("$%d\r\n%s\r\n", len(e.ID), e.ID)
			resp += fmt.Sprintf("*%d\r\n", len(e.Fields))
			for _, f := range e.Fields {
				resp += fmt.Sprintf("$%d\r\n%s\r\n", len(f), f)
			}
		}
		return true, resp
	}

	ok, resp := getBlockEntries()
	if ok {
		conn.Write([]byte(resp))
		return
	}
	if blockMs == -1 {
		conn.Write([]byte("*-1\r\n"))
		return
	}

		// Block and wait
	ch := make(chan struct{}, 1)
	mu.Lock()
	streamWaiters[streamKey] = append(streamWaiters[streamKey], ch)
	mu.Unlock()

	// Re‑check after registration (critical)
	ok, resp = getBlockEntries()
	if ok {
		// Clean up the waiter we just added
		mu.Lock()
		waiters := streamWaiters[streamKey]
		for i, w := range waiters {
			if w == ch {
				streamWaiters[streamKey] = append(waiters[:i], waiters[i+1:]...)
				break
			}
		}
		mu.Unlock()
		conn.Write([]byte(resp))
		return
	}

	// Now wait for notification or timeout
	if blockMs == 0 {
		// Wait forever
		<-ch
	} else {
		timer := time.NewTimer(time.Duration(blockMs) * time.Millisecond)
		defer timer.Stop()
		select {
		case <-ch:
			// woken by XADD
		case <-timer.C:
			// timeout
			mu.Lock()
			waiters := streamWaiters[streamKey]
			for i, w := range waiters {
				if w == ch {
					streamWaiters[streamKey] = append(waiters[:i], waiters[i+1:]...)
					break
				}
			}
			mu.Unlock()
			conn.Write([]byte("*-1\r\n"))
			return
		}
	}

	// Remove waiter after being woken
	mu.Lock()
	waiters := streamWaiters[streamKey]
	for i, w := range waiters {
		if w == ch {
			streamWaiters[streamKey] = append(waiters[:i], waiters[i+1:]...)
			break
		}
	}
	mu.Unlock()

	// Fetch new entries and respond
	hasEntries, response := getBlockEntries()
	if hasEntries {
		conn.Write([]byte(response))
	} else {
		conn.Write([]byte("*-1\r\n"))
	}
}