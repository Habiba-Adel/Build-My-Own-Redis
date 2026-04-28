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
	// Parse BLOCK value
	blockMs := -1
	for i := 0; i < len(splitted); i++ {
		if strings.ToUpper(splitted[i]) == "BLOCK" {
			if i+1 < len(splitted) {
				blockMs, _ = strconv.Atoi(splitted[i+1])
			}
			break
		}
	}
	
	// Find STREAMS keyword
	streamsIndex := -1
	for i := 0; i < len(splitted); i++ {
		if strings.ToUpper(splitted[i]) == "STREAMS" {
			streamsIndex = i
			break
		}
	}
	
	if streamsIndex == -1 {
		conn.Write([]byte("-ERR wrong number of arguments\r\n"))
		return
	}
	
	// Get stream key and start ID
	if streamsIndex+2 >= len(splitted) {
		conn.Write([]byte("-ERR wrong number of arguments\r\n"))
		return
	}
	
	streamKey := splitted[streamsIndex+1]
	startID := splitted[streamsIndex+2]
	
	// Parse start ID
	var startMs, startSeq int
	if startID == "$" {
		// $ means get the last ID in the stream
		mu.Lock()
		value, exists := db[streamKey]
		mu.Unlock()
		if exists && value.keyType == "stream" && len(value.streamValue) > 0 {
			lastEntry := value.streamValue[len(value.streamValue)-1]
			parts := strings.Split(lastEntry.ID, "-")
			startMs, _ = strconv.Atoi(parts[0])
			startSeq, _ = strconv.Atoi(parts[1])
		} else {
			startMs = 0
			startSeq = 0
		}
	} else {
		parts := strings.Split(startID, "-")
		startMs, _ = strconv.Atoi(parts[0])
		startSeq = 0
		if len(parts) == 2 {
			startSeq, _ = strconv.Atoi(parts[1])
		}
	}
	
	// Helper function to check for new entries
	getNewEntries := func() (bool, string) {
		mu.Lock()
		value, exists := db[streamKey]
		mu.Unlock()
		
		if !exists || value.keyType != "stream" {
			return false, ""
		}
		
		var matching []StreamEntry
		for _, entry := range value.streamValue {
			parts := strings.Split(entry.ID, "-")
			entryMs, _ := strconv.Atoi(parts[0])
			entrySeq, _ := strconv.Atoi(parts[1])
			
			// Strictly greater than start ID
			if entryMs > startMs || (entryMs == startMs && entrySeq > startSeq) {
				matching = append(matching, entry)
			}
		}
		
		if len(matching) == 0 {
			return false, ""
		}
		
		// Build response
		response := fmt.Sprintf("*1\r\n*2\r\n$%d\r\n%s\r\n*%d\r\n", 
			len(streamKey), streamKey, len(matching))
		
		for _, entry := range matching {
			response += "*2\r\n"
			response += fmt.Sprintf("$%d\r\n%s\r\n", len(entry.ID), entry.ID)
			response += fmt.Sprintf("*%d\r\n", len(entry.Fields))
			for _, f := range entry.Fields {
				response += fmt.Sprintf("$%d\r\n%s\r\n", len(f), f)
			}
		}
		
		return true, response
	}
	
	// Check for existing entries first
	hasEntries, response := getNewEntries()
	if hasEntries {
		conn.Write([]byte(response))
		return
	}
	
	// If no BLOCK parameter, return null
	if blockMs == -1 {
		conn.Write([]byte("*-1\r\n"))
		return
	}
	
	// BLOCKING MODE
	ch := make(chan struct{}, 1)
	
	// Register waiter
	mu.Lock()
	streamWaiters[streamKey] = append(streamWaiters[streamKey], ch)
	mu.Unlock()
	
	// Re-check after registering (in case data arrived between check and registration)
	hasEntries, response = getNewEntries()
	if hasEntries {
		// Clean up waiter
		mu.Lock()
		waiters := streamWaiters[streamKey]
		for i, waiter := range waiters {
			if waiter == ch {
				streamWaiters[streamKey] = append(waiters[:i], waiters[i+1:]...)
				break
			}
		}
		mu.Unlock()
		conn.Write([]byte(response))
		return
	}
	
	// Wait for data or timeout
	var timeout <-chan time.Time
	if blockMs > 0 {
		timeout = time.After(time.Duration(blockMs) * time.Millisecond)
	}
	
	select {
	case <-ch:
		// Got notified of new data
	case <-timeout:
		// Timeout occurred
		// Clean up waiter
		mu.Lock()
		waiters := streamWaiters[streamKey]
		for i, waiter := range waiters {
			if waiter == ch {
				streamWaiters[streamKey] = append(waiters[:i], waiters[i+1:]...)
				break
			}
		}
		mu.Unlock()
		conn.Write([]byte("*-1\r\n"))
		return
	}
	
	// We were unblocked, now get the data
	// Remove waiter first
	mu.Lock()
	waiters := streamWaiters[streamKey]
	for i, waiter := range waiters {
		if waiter == ch {
			streamWaiters[streamKey] = append(waiters[:i], waiters[i+1:]...)
			break
		}
	}
	mu.Unlock()
	
	// Get the new entries
	hasEntries, response = getNewEntries()
	if hasEntries {
		conn.Write([]byte(response))
	} else {
		conn.Write([]byte("*-1\r\n"))
	}
}