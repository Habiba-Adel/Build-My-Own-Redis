// this file hasing the all structs and types we need it in the code 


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

//now each client in redis can be in transaction mode or in the normal mode so i need to know 
type ClientState struct {
    inTransaction bool
	queuedCommands  []Command

//each connection can say for specific keys to be watched so we will store the whole keys the client asked about ti and store for it boolean if it is watched or no
	watchedKeys map[string]bool
}

type Command struct {
    name string
    args []string
}





//there is a note that redis is storing the numbers as strings 