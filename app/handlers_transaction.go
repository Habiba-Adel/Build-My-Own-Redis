//the file will handle all the commands of the transactions section stages

package main

import (
	"net"
	"fmt"
)



// handleMULTI starts a transaction and entering the client in the transaction mode
func handleMULTI(conn net.Conn, splitted []string) {
	state := getClientState(conn)
	if state.inTransaction {//and if the client is already in the transaction mode we will need to error him 
		conn.Write([]byte("-ERR MULTI calls can not be nested\r\n"))
		return
	}

	state.inTransaction = true
	conn.Write([]byte("+OK\r\n"))
}



func handleEXEC(conn net.Conn, splitted []string) {
	state := getClientState(conn)

	if !state.inTransaction {
		conn.Write([]byte("-ERR EXEC without MULTI\r\n"))
		return
	}

	// exit transaction mode
	state.inTransaction = false


	//now if the client is already in the transaction mode we need to handle the empty transactions
	if len(state.queuedCommands) == 0 {
		conn.Write([]byte("*0\r\n"))
		return
	}


	//otherwise we will execute all queued commands and collect responses to write it in the connection
	responses := []string{}
	for _, cmd := range state.queuedCommands {
		resp := executeCommand(conn, cmd.command, cmd.splitted)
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