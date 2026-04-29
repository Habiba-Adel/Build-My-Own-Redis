//the file will handle all the commands of the transactions section stages

package main

import (
	"net"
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


	//now if the client is already in the transaction mode we need to handle the empty transactions
	if len(state.queuedCommands) == 0 {
		//and we will return the client into the normal mode again cause it execute left out
		state.inTransaction = false
		conn.Write([]byte("*0\r\n"))
		return
	}

}