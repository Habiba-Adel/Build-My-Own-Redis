package main

import(
	"net"
	"fmt"
)

//here it just the function that to can know and control if the command will be excuted immediately or no based on the client state

func routeCommand(conn net.Conn, command string, splitted []string) {
    state := getClientState(conn)

	//so if the client in the transaction mode and not multi and exec just store it in the queue
    if state.inTransaction &&
       command != "MULTI" &&
       command != "EXEC" {

		//now we just need to store it insdie the queue of the client and just go away 
        queueCommand(state, command, splitted)
        conn.Write([]byte("+QUEUED\r\n"))
        return
    }


	//and then here we will put the switch case for all commands to route them from here directly 
	switch command {
		case "PING":
			handlePING(conn, splitted)
		case "ECHO":
			handleECHO(conn, splitted)
		case "SET":
			handleSET(conn, splitted)
		case "GET":
			handleGET(conn, splitted)
		case "RPUSH":
			handleRPUSH(conn, splitted)
		case "LPUSH":
			handleLPUSH(conn, splitted)
		case "LRANGE":
			handleLRANGE(conn, splitted)
		case "LLEN":
			handleLLEN(conn, splitted)
		case "LPOP":
			handleLPOP(conn, splitted)
		case "BLPOP":
			handleBLPOP(conn, splitted)
		case "TYPE":
			handleTYPE(conn, splitted)
		case "XADD":
			handleXADD(conn, splitted)
		case "XRANGE":
			handleXRANGE(conn, splitted)
		case "XREAD":
			handleXREAD(conn, splitted)
		case "INCR":
			handleINCR(conn, splitted)
		case "MULTI":
			handleMULTI(conn, splitted)
		case "EXEC":
			handleEXEC(conn, splitted)
		default:
			conn.Write([]byte(fmt.Sprintf("-ERR unknown command '%s'\r\n", command)))
		}

   
}