package main

import (
	"fmt"
	"net"
	"strconv"
	"strings"
	"time"
)

func handlePING(conn net.Conn, splitted []string) {
	conn.Write([]byte("+PONG\r\n"))
}

func handleECHO(conn net.Conn, splitted []string) {
	echoMessage := splitted[4]
	conn.Write([]byte(fmt.Sprintf("$%d\r\n%s\r\n", len(echoMessage), echoMessage)))
}

func handleSET(conn net.Conn, splitted []string) {
	mu.Lock()
	defer mu.Unlock()
	
	key := splitted[4]
	value := splitted[6]
	
	if len(splitted) > 8 && strings.ToUpper(splitted[8]) == "PX" {
		expireSeconds := splitted[10]
		expireSecondsInt, err := strconv.Atoi(expireSeconds)
		if err != nil {
			fmt.Println("invalid expire time:", err)
		}
		settedValue := time.Now().Add(time.Duration(expireSecondsInt) * time.Millisecond)
		db[key] = ValueType{keyType: "string", valueexpire: ValueWithExpire{value: value, expireTime: settedValue}}
	} else {
		db[key] = ValueType{keyType: "string", valueexpire: ValueWithExpire{value: value, expireTime: time.Time{}}}
	}
	conn.Write([]byte("+OK\r\n"))
}

func handleGET(conn net.Conn, splitted []string) {
	mu.Lock()
	key := splitted[4]
	value, exists := db[key]
	mu.Unlock()
	
	if !exists || (!value.valueexpire.expireTime.IsZero() && time.Now().After(value.valueexpire.expireTime)) {
		conn.Write([]byte("$-1\r\n"))
	} else {
		conn.Write([]byte(fmt.Sprintf("$%d\r\n%s\r\n", len(value.valueexpire.value), value.valueexpire.value)))
	}
}

func handleTYPE(conn net.Conn, splitted []string) {
	keyName := splitted[4]
	value, existed := db[keyName]
	if !existed {
		conn.Write([]byte("+none\r\n"))
	} else {
		conn.Write([]byte(fmt.Sprintf("+%s\r\n", value.keyType)))
	}
}


func handleINCR(conn net.Conn, splitted []string) {

	//first thing just check 
	if len(splitted) < 5 {
		conn.Write([]byte("-ERR wrong number of arguments for 'incr' command\r\n"))
		return
	}


	key := splitted[4]

	mu.Lock()
	defer mu.Unlock()

	val, exists := db[key]
	var current int

	if !exists {
		//cause if it is not existed we will put its value as 1 
		current = 0
	} else {
		// check type cause if it is streams or list just bye bye
		if val.keyType != "string" {
			conn.Write([]byte("-ERR WRONGTYPE Operation against a key holding the wrong kind of value\r\n"))
			return
		}
		// Check expiration
		if !val.valueexpire.expireTime.IsZero() && time.Now().After(val.valueexpire.expireTime) {
			// Key expired, treat as non-existent
			current = 0
		} else {
			// Parse current value as integer cause redis is storing the numbers as strings
			var err error
			current, err = strconv.Atoi(val.valueexpire.value)
			if err != nil {
				conn.Write([]byte("-ERR value is not an integer or out of range\r\n"))
				return
			}
		}
	}

	// now just we need to increment
	current++
	//and then converting it back into string
	newValue := strconv.Itoa(current)

	// Store back 
	db[key] = ValueType{
		keyType:     "string",
		valueexpire: ValueWithExpire{value: newValue, expireTime: time.Time{}},
	}

	// and here we return the updated current value
	conn.Write([]byte(fmt.Sprintf(":%d\r\n", current)))
}