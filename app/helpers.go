package main


//this file is for utils and for the sates functions


import (
	"fmt"
	"strconv"
	"strings"
	"time"
	"net"
)

// For XRANGE: parse start and end IDs
func parseStreamRangeID(id string) (int, int) {
	parts := strings.Split(id, "-")
	ms, _ := strconv.Atoi(parts[0])
	seq := 0
	if len(parts) == 2 && parts[1] != "*" {
		seq, _ = strconv.Atoi(parts[1])
	}
	return ms, seq
}

// For XADD: generate or validate stream IDs 
func generateStreamID(streamKey, entryID string) (string, bool, string) {
	var ms, seq int
	
	// Special check for "0-0" first (must be rejected with specific message)
	if entryID == "0-0" {
		return "", false, "0-0"
	}
	
	if entryID == "*" {
		ms = int(time.Now().UnixMilli())
		mu.Lock()
		if _, ok := streamSeq[streamKey]; !ok {
			streamSeq[streamKey] = make(map[int]int)
		}
		lastSeq, exists := streamSeq[streamKey][ms]
		if !exists {
			seq = 0
		} else {
			seq = lastSeq + 1
		}
		streamSeq[streamKey][ms] = seq
		mu.Unlock()
		return fmt.Sprintf("%d-%d", ms, seq), true, ""
	}
	
	// Then check format
	parts := strings.Split(entryID, "-")
	if len(parts) != 2 {
		return "", false, "invalid format"
	}
	
	var err error
	ms, err = strconv.Atoi(parts[0])
	if err != nil {
		return "", false, "invalid ms"
	}
	
	if parts[1] == "*" {
		mu.Lock()
		if _, ok := streamSeq[streamKey]; !ok {
			streamSeq[streamKey] = make(map[int]int)
		}
		lastSeq, exists := streamSeq[streamKey][ms]
		if !exists {
			if ms == 0 {
				seq = 1
			} else {
				seq = 0
			}
		} else {
			seq = lastSeq + 1
		}
		streamSeq[streamKey][ms] = seq
		mu.Unlock()
	} else {
		seq, err = strconv.Atoi(parts[1])
		if err != nil {
			return "", false, "invalid seq"
		}
	}
	
	// Check for 0-0 after parsing (should have been caught earlier, but safe check)
	if ms == 0 && seq == 0 {
		return "", false, "0-0"
	}
	
	return fmt.Sprintf("%d-%d", ms, seq), true, ""
}



// this helper functions for the transactions commands
func getClientState(conn net.Conn) *ClientState {
	//it takes the key which is conn and return the pointer of the struct object cause when making edits on it to be saved 
    clientsMu.Lock()
    defer clientsMu.Unlock()

    state, exists := clients[conn]
	//and this is lazt initilization just make it when it is asked 
    if !exists {
        state = &ClientState{}
		//just make one and save its pointer in the map
        clients[conn] = state
    }

    return state
}


func removeClient(conn net.Conn) {
    clientsMu.Lock()
    delete(clients, conn)
    clientsMu.Unlock()
}


func queueCommand(state *ClientState, command string, splitted []string) {
	args := parseArgs(splitted)
	
	
	cmd := Command{
		name: command,
		args: args,
	}

	state.queuedCommands = append(state.queuedCommands, cmd)
}



func parseArgs(splitted []string) []string {
	var args []string

	for i := 0; i < len(splitted); i++ {
		
		if strings.HasPrefix(splitted[i], "$") {
			//so that means the next one for it is the arg
			if i+1 < len(splitted) {
				args = append(args, splitted[i+1])
			}
		}
	}


//cause the args array will have in index 0 the command name too so we will need to exclude it 
	return args[1:]
}