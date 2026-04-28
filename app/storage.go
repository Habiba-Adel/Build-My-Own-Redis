package main

import (
	"sync"
)

var (
	db            = make(map[string]ValueType)
	mu            sync.Mutex
	waiters       = make(map[string][]chan string)
	streamWaiters = make(map[string][]chan struct{})
	streamSeq     = make(map[string]map[int]int)
)