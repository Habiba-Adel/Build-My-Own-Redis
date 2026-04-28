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