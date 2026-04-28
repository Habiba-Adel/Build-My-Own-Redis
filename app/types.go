package main

import "time"

type ValueWithExpire struct {
	value      string
	expireTime time.Time
}

type StreamEntry struct {
	ID     string
	Fields []string
}

type ValueType struct {
	keyType     string
	valueexpire ValueWithExpire
	listValue   []string
	streamValue []StreamEntry
}