//and this file hasing the all shared resources 



package main

import (
	//we will need to use the syn library that enable us to deal with the concurrency issues and will enable us to make lock
	"sync"
	"net"
)


//rather than writing var db var mu go enable us to can define mroe than one variable in the same time by using var ()
var (
	db            = make(map[string]ValueType)
	//lock that we will use it to protect the shared resources 
	mu            sync.Mutex
	waiters       = make(map[string][]chan string)//here we sending the data
	
	streamWaiters = make(map[string][]chan struct{})//and here we just juse the channel for signals
	streamSeq     = make(map[string]map[int]int)


	//for handling the transactions section we need to save and know each client state
	//and the key will be the client connection cause each client will have its own unique connection
	clients = make(map[net.Conn]*ClientState)
    clientsMu sync.Mutex//and we will make for it lock too cause the map is shared resource

//now in boolean there is c1 can make it true and then client 2 will make it false? no once it beocming true it will still true
    keyVersions = make(map[string]int) // tracks which keys were modified


	//for the replication relationship
	replicas   = make([]net.Conn, 0)
    replicasMu sync.Mutex
)


/*
in the go the channels there is 2 usage for it the first one is to sending the data through teh channel or the
second is to sending just a singnal to notify the reciever that there is an event happened so come on 







*/



var writeCommands = map[string]bool{
    "SET":   true,
    "DEL":   true,
    "INCR":  true,
    "RPUSH": true,
    "LPUSH": true,
    "LPOP":  true,
    "XADD":  true,
}