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
	blockIdx := -1
	for i := 2; i < len(splitted); i++ {
		if strings.EqualFold(splitted[i], "BLOCK") && i+2 < len(splitted) {
			blockMs, _ = strconv.Atoi(splitted[i+2])
			blockIdx = i
			break
		}
	}

	// Find STREAMS keyword
	streamsIdx := -1
	for i := 2; i < len(splitted); i++ {
		if strings.EqualFold(splitted[i], "STREAMS") {
			streamsIdx = i
			break
		}
	}
	if streamsIdx == -1 || streamsIdx+2 >= len(splitted) {
		conn.Write([]byte("-ERR wrong number of arguments\r\n"))
		return
	}

	// Extract keys and startIDs from the splitted slice.
	// After STREAMS, we have alternating length‑value pairs for keys and IDs.
	// Each key uses 2 tokens (length, value), each ID uses 2 tokens.
	// So total streams = (remaining tokens) / 4.
	start := streamsIdx + 1
	remaining := len(splitted) - start
	numStreams := remaining / 4

	keys := make([]string, numStreams)
	startIDs := make([]string, numStreams)
	for i := 0; i < numStreams; i++ {
		// key value is at start + i*4 + 1
		keys[i] = splitted[start+i*4+1]
		// startID value is at start + i*4 + 3
		startIDs[i] = splitted[start+i*4+3]
	}

	// Helper: get entries for one stream that are strictly greater than the given ID
	getEntriesForStream := func(streamKey, startID string) (bool, string) {
		// Parse start ID
		var startMs, startSeq int
		if startID == "$" {
			mu.Lock()
			val, exists := db[streamKey]
			mu.Unlock()
			if exists && val.keyType == "stream" && len(val.streamValue) > 0 {
				last := val.streamValue[len(val.streamValue)-1]
				parts := strings.Split(last.ID, "-")
				startMs, _ = strconv.Atoi(parts[0])
				startSeq, _ = strconv.Atoi(parts[1])
			} else {
				startMs, startSeq = 0, 0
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
		val, exists := db[streamKey]
		mu.Unlock()
		if !exists || val.keyType != "stream" {
			return false, ""
		}

		var matching []StreamEntry
		for _, entry := range val.streamValue {
			parts := strings.Split(entry.ID, "-")
			entryMs, _ := strconv.Atoi(parts[0])
			entrySeq, _ := strconv.Atoi(parts[1])
			if entryMs > startMs || (entryMs == startMs && entrySeq > startSeq) {
				matching = append(matching, entry)
			}
		}
		if len(matching) == 0 {
			return false, ""
		}
		// RESP for one stream: *2\r\n$len(key)\r\nkey\r\n*len(matching)\r\n...
		resp := fmt.Sprintf("*2\r\n$%d\r\n%s\r\n*%d\r\n", len(streamKey), streamKey, len(matching))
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

	// ---- NON‑BLOCKING CASE (multiple streams) ----
	if blockMs == -1 {
		var responses []string
		for i := 0; i < numStreams; i++ {
			has, resp := getEntriesForStream(keys[i], startIDs[i])
			if has {
				responses = append(responses, resp)
			}
		}
		if len(responses) == 0 {
			conn.Write([]byte("*-1\r\n"))
		} else {
			final := fmt.Sprintf("*%d\r\n", len(responses))
			for _, r := range responses {
				final += r
			}
			conn.Write([]byte(final))
		}
		return
	}

	// ---- BLOCKING CASE (only single stream supported, as required by earlier tests) ----
	if numStreams != 1 {
		conn.Write([]byte("-ERR blocking XREAD with multiple streams not implemented\r\n"))
		return
	}

	streamKey := keys[0]
	startID := startIDs[0]

	// Parse start ID for blocking
	var startMs, startSeq int
	if startID == "$" {
		mu.Lock()
		val, exists := db[streamKey]
		mu.Unlock()
		if exists && val.keyType == "stream" && len(val.streamValue) > 0 {
			last := val.streamValue[len(val.streamValue)-1]
			parts := strings.Split(last.ID, "-")
			startMs, _ = strconv.Atoi(parts[0])
			startSeq, _ = strconv.Atoi(parts[1])
		} else {
			startMs, startSeq = 0, 0
		}
	} else {
		parts := strings.Split(startID, "-")
		startMs, _ = strconv.Atoi(parts[0])
		startSeq = 0
		if len(parts) == 2 {
			startSeq, _ = strconv.Atoi(parts[1])
		}
	}

	getNewEntries := func() (bool, string) {
		mu.Lock()
		val, exists := db[streamKey]
		mu.Unlock()
		if !exists || val.keyType != "stream" {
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
		resp := fmt.Sprintf("*1\r\n*2\r\n$%d\r\n%s\r\n*%d\r\n",
			len(streamKey), streamKey, len(matching))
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

	hasEntries, response := getNewEntries()
	if hasEntries {
		conn.Write([]byte(response))
		return
	}

	if blockMs == -1 {
		conn.Write([]byte("*-1\r\n"))
		return
	}

	ch := make(chan struct{}, 1)
	mu.Lock()
	streamWaiters[streamKey] = append(streamWaiters[streamKey], ch)
	mu.Unlock()

	hasEntries, response = getNewEntries()
	if hasEntries {
		mu.Lock()
		waiters := streamWaiters[streamKey]
		for i, w := range waiters {
			if w == ch {
				streamWaiters[streamKey] = append(waiters[:i], waiters[i+1:]...)
				break
			}
		}
		mu.Unlock()
		conn.Write([]byte(response))
		return
	}

	timer := time.NewTimer(time.Duration(blockMs) * time.Millisecond)
	defer timer.Stop()

	select {
	case <-ch:
	case <-timer.C:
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

	mu.Lock()
	waiters := streamWaiters[streamKey]
	for i, w := range waiters {
		if w == ch {
			streamWaiters[streamKey] = append(waiters[:i], waiters[i+1:]...)
			break
		}
	}
	mu.Unlock()

	hasEntries, response = getNewEntries()
	if hasEntries {
		conn.Write([]byte(response))
	} else {
		conn.Write([]byte("*-1\r\n"))
	}
}
