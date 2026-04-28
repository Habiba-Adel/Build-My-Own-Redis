package main

import (
	"fmt"
)

func writeSimpleString(conn, s string) []byte {
	return []byte(fmt.Sprintf("+%s\r\n", s))
}

func writeBulkString(s string) []byte {
	if s == "" {
		return []byte("$-1\r\n")
	}
	return []byte(fmt.Sprintf("$%d\r\n%s\r\n", len(s), s))
}

func writeInteger(n int) []byte {
	return []byte(fmt.Sprintf(":%d\r\n", n))
}

func writeError(err string) []byte {
	return []byte(fmt.Sprintf("-ERR %s\r\n", err))
}

func writeArray(items []string) []byte {
	if items == nil {
		return []byte("*-1\r\n")
	}
	result := fmt.Sprintf("*%d\r\n", len(items))
	for _, item := range items {
		result += string(writeBulkString(item))
	}
	return []byte(result)
}

func writeNull() []byte {
	return []byte("$-1\r\n")
}