package main

import (
	"fmt"
	"net"
	"strconv"
	"time"
)

func handleRPUSH(conn net.Conn, splitted []string) {
	listKey := splitted[4]
	mu.Lock()
	value, exists := db[listKey]
	
	if !exists {
		db[listKey] = ValueType{keyType: "list", listValue: []string{}}
		currentSize := len(db[listKey].listValue)
		for i := 6; i < len(splitted); i += 2 {
			newItem := splitted[i]
			if len(waiters[listKey]) > 0 {
				ch := waiters[listKey][0]
				waiters[listKey] = waiters[listKey][1:]
				ch <- newItem
			} else {
				db[listKey] = ValueType{keyType: "list", listValue: append(db[listKey].listValue, newItem)}
			}
		}
		mu.Unlock()
		itemsInCommand := (len(splitted) - 6) / 2
		conn.Write([]byte(fmt.Sprintf(":%d\r\n", itemsInCommand+currentSize)))
	} else {
		if value.keyType != "list" {
			mu.Unlock()
			conn.Write([]byte("-ERR wrong type of value\r\n"))
		} else {
			currentSize := len(db[listKey].listValue)
			for i := 6; i < len(splitted); i += 2 {
				newItem := splitted[i]
				if len(waiters[listKey]) > 0 {
					ch := waiters[listKey][0]
					waiters[listKey] = waiters[listKey][1:]
					ch <- newItem
				} else {
					db[listKey] = ValueType{keyType: "list", listValue: append(db[listKey].listValue, newItem)}
				}
			}
			mu.Unlock()
			itemsInCommand := (len(splitted) - 6) / 2
			conn.Write([]byte(fmt.Sprintf(":%d\r\n", itemsInCommand+currentSize)))
		}
	}
}

func handleLPUSH(conn net.Conn, splitted []string) {
	listKey := splitted[4]
	mu.Lock()
	value, exists := db[listKey]
	
	if !exists {
		db[listKey] = ValueType{keyType: "list", listValue: []string{}}
		currentSize := len(db[listKey].listValue)
		for i := 6; i < len(splitted); i += 2 {
			newItem := splitted[i]
			if len(waiters[listKey]) > 0 {
				ch := waiters[listKey][0]
				waiters[listKey] = waiters[listKey][1:]
				ch <- newItem
			} else {
				db[listKey] = ValueType{keyType: "list", listValue: append([]string{newItem}, db[listKey].listValue...)}
			}
		}
		mu.Unlock()
		itemsInCommand := (len(splitted) - 6) / 2
		conn.Write([]byte(fmt.Sprintf(":%d\r\n", itemsInCommand+currentSize)))
	} else {
		if value.keyType != "list" {
			mu.Unlock()
			conn.Write([]byte("-ERR wrong type of value\r\n"))
		} else {
			currentSize := len(db[listKey].listValue)
			for i := 6; i < len(splitted); i += 2 {
				newItem := splitted[i]
				if len(waiters[listKey]) > 0 {
					ch := waiters[listKey][0]
					waiters[listKey] = waiters[listKey][1:]
					ch <- newItem
				} else {
					db[listKey] = ValueType{keyType: "list", listValue: append([]string{newItem}, db[listKey].listValue...)}
				}
			}
			mu.Unlock()
			itemsInCommand := (len(splitted) - 6) / 2
			conn.Write([]byte(fmt.Sprintf(":%d\r\n", itemsInCommand+currentSize)))
		}
	}
}

func handleLRANGE(conn net.Conn, splitted []string) {
	if len(splitted) < 9 {
		conn.Write([]byte("*0\r\n"))
		return
	}
	
	listKey := splitted[4]
	startIndexStr := splitted[6]
	endIndexStr := splitted[8]
	
	startIndex, err := strconv.Atoi(startIndexStr)
	if err != nil {
		conn.Write([]byte("*0\r\n"))
		return
	}
	endIndex, err := strconv.Atoi(endIndexStr)
	if err != nil {
		conn.Write([]byte("*0\r\n"))
		return
	}
	
	mu.Lock()
	value, exists := db[listKey]
	mu.Unlock()
	
	if !exists {
		conn.Write([]byte("*0\r\n"))
		return
	}
	
	if value.keyType != "list" {
		conn.Write([]byte("-ERR wrong type of value\r\n"))
		return
	}
	
	listLen := len(value.listValue)
	if startIndex < 0 {
		startIndex = listLen + startIndex
	}
	if endIndex < 0 {
		endIndex = listLen + endIndex
	}
	if startIndex < 0 {
		startIndex = 0
	}
	if endIndex >= listLen {
		endIndex = listLen - 1
	}
	if startIndex < 0 || endIndex < 0 || startIndex >= listLen || startIndex > endIndex {
		conn.Write([]byte("*0\r\n"))
		return
	}
	
	var result []string
	for i := startIndex; i <= endIndex; i++ {
		result = append(result, value.listValue[i])
	}
	
	response := fmt.Sprintf("*%d\r\n", len(result))
	for _, item := range result {
		response += fmt.Sprintf("$%d\r\n%s\r\n", len(item), item)
	}
	conn.Write([]byte(response))
}

func handleLLEN(conn net.Conn, splitted []string) {
	listKey := splitted[4]
	mu.Lock()
	value, exists := db[listKey]
	mu.Unlock()
	
	if !exists {
		conn.Write([]byte(":0\r\n"))
	} else if value.keyType != "list" {
		conn.Write([]byte("-ERR wrong type of value\r\n"))
	} else {
		conn.Write([]byte(fmt.Sprintf(":%d\r\n", len(value.listValue))))
	}
}

func handleLPOP(conn net.Conn, splitted []string) {
	listKey := splitted[4]
	mu.Lock()
	value, exists := db[listKey]
	
	if !exists {
		mu.Unlock()
		conn.Write([]byte("$-1\r\n"))
		return
	}
	
	if value.keyType != "list" {
		mu.Unlock()
		conn.Write([]byte("-ERR wrong type of value\r\n"))
		return
	}
	
	if len(value.listValue) == 0 {
		mu.Unlock()
		conn.Write([]byte("$-1\r\n"))
		return
	}
	
	count := 1
	if len(splitted) > 6 {
		countStr := splitted[6]
		countInt, err := strconv.Atoi(countStr)
		if err != nil {
			mu.Unlock()
			conn.Write([]byte("$-1\r\n"))
			return
		}
		count = countInt
	}
	
	if count > len(value.listValue) {
		count = len(value.listValue)
	}
	
	var removedItems []string
	for i := 0; i < count; i++ {
		removedItems = append(removedItems, value.listValue[0])
		value.listValue = value.listValue[1:]
	}
	db[listKey] = value
	mu.Unlock()
	
	if count == 1 {
		conn.Write([]byte(fmt.Sprintf("$%d\r\n%s\r\n", len(removedItems[0]), removedItems[0])))
	} else {
		response := fmt.Sprintf("*%d\r\n", len(removedItems))
		for _, item := range removedItems {
			response += fmt.Sprintf("$%d\r\n%s\r\n", len(item), item)
		}
		conn.Write([]byte(response))
	}
}

func handleBLPOP(conn net.Conn, splitted []string) {
	listKey := splitted[4]
	timeoutSeconds := 0.0
	
	if len(splitted) > 6 {
		timeoutStr := splitted[6]
		timeoutFloat, err := strconv.ParseFloat(timeoutStr, 64)
		if err != nil {
			conn.Write([]byte("*-1\r\n"))
			return
		}
		timeoutSeconds = timeoutFloat
	}
	
	mu.Lock()
	value, exists := db[listKey]
	
	if !exists || len(value.listValue) == 0 {
		ch := make(chan string)
		waiters[listKey] = append(waiters[listKey], ch)
		mu.Unlock()
		
		if timeoutSeconds == 0 {
			removedItem := <-ch
			conn.Write([]byte(fmt.Sprintf("*2\r\n$%d\r\n%s\r\n$%d\r\n%s\r\n", len(listKey), listKey, len(removedItem), removedItem)))
		} else {
			select {
			case removedItem := <-ch:
				conn.Write([]byte(fmt.Sprintf("*2\r\n$%d\r\n%s\r\n$%d\r\n%s\r\n", len(listKey), listKey, len(removedItem), removedItem)))
			case <-time.After(time.Duration(timeoutSeconds * float64(time.Second))):
				mu.Lock()
				chans := waiters[listKey]
				for i, c := range chans {
					if c == ch {
						waiters[listKey] = append(chans[:i], chans[i+1:]...)
						break
					}
				}
				mu.Unlock()
				conn.Write([]byte("*-1\r\n"))
			}
		}
	} else {
		if value.keyType != "list" {
			mu.Unlock()
			conn.Write([]byte("-ERR wrong type of value\r\n"))
			return
		}
		if len(value.listValue) > 0 {
			removedItem := value.listValue[0]
			value.listValue = value.listValue[1:]
			db[listKey] = value
			mu.Unlock()
			conn.Write([]byte(fmt.Sprintf("*2\r\n$%d\r\n%s\r\n$%d\r\n%s\r\n", len(listKey), listKey, len(removedItem), removedItem)))
			return
		}
	}
}