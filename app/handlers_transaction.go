//the file will handle all the commands of the transactions section stages

package main

import (
	"net"
	"fmt"
)



// handleMULTI starts a transaction and entering the client in the transaction mode
func handleMULTI(conn net.Conn) string {
	state := getClientState(conn)
	if state.inTransaction {//and if the client is already in the transaction mode we will need to error him 
		return "-ERR MULTI calls can not be nested\r\n"
	}

	state.inTransaction = true
	return "+OK\r\n"
}



func handleEXEC(conn net.Conn, splitted []string) {
	state := getClientState(conn)

	if !state.inTransaction {
		conn.Write([]byte("-ERR EXEC without MULTI\r\n"))
		return
	}

	// exit transaction mode
	state.inTransaction = false


    ///now here before starting the exec logic we need first to check about the watched keys
	mu.Lock()
    aborted := false
    for key, versionAtWatch := range state.watchedKeys {
    if keyVersions[key] != versionAtWatch {
        aborted = true
        break
    }
}
    mu.Unlock()


	//and then making the all watching keys for the current client empty 
	state.watchedKeys = nil

    if aborted {
        state.queuedCommands = nil
        conn.Write([]byte("*-1\r\n"))
        return
    }


	//now if the client is already in the transaction mode we need to handle the empty transactions
	if len(state.queuedCommands) == 0 {
		conn.Write([]byte("*0\r\n"))
		return
	}


	//otherwise we will execute all queued commands and collect responses to write it in the connection
	responses := []string{}
	for _, cmd := range state.queuedCommands {
		resp := executeCommand(conn, cmd.name, cmd.args)
		responses = append(responses, resp)
	}

	// clear the queue
	state.queuedCommands = nil

	// build and send the RESP array
	result := fmt.Sprintf("*%d\r\n", len(responses))
	for _, r := range responses {
		result += r
	}
	conn.Write([]byte(result))

}




func handleDISCARD(conn net.Conn) string {
	state := getClientState(conn)

	if !state.inTransaction {
		return "-ERR DISCARD without MULTI\r\n"
	}

	state.watchedKeys = nil
	state.queuedCommands = nil

	state.inTransaction = false

	return "+OK\r\n"
}





//redis is dealing with the watch as long term state for the connection so we will need unwatch too command to handle this 
func handleWATCH(conn net.Conn, splitted []string) string {
	state := getClientState(conn)

	if state.inTransaction {
		return "-ERR WATCH inside MULTI is not allowed\r\n"
	}

	if state.watchedKeys == nil {
		//if the key not existed so we will make an entity for it first
		state.watchedKeys = make(map[string]int)
	}


	//now the watch command can take more than one key in the same command so we need to handle them 
	//so this loop will handle either the watch command has only one key or more than one
	
	
	//when the client making watch command it is from now making snapshot so we need to delete the dirty of the keys that this client want to watch before 
	
	mu.Lock()
	for i := 4; i < len(splitted); i += 2 {
        key := splitted[i]
        if key != "" {
            state.watchedKeys[key] = keyVersions[key]
        }
    }

	mu.Unlock()
	return "+OK\r\n"
}


//although we clear them in the exec but that unwatch is for handle it for the long term is the connection 
func handleUNWATCH(conn net.Conn) string {
	state := getClientState(conn)

	//make new one which will already delete the previous ones
	state.watchedKeys = make(map[string]int)

	return "+OK\r\n"
}