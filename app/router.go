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
       command != "EXEC" &&
       command != "DISCARD"&&
	   command != "WATCH"  {

		//now we just need to store it insdie the queue of the client and just go away 
        queueCommand(state, command, splitted)
        conn.Write([]byte("+QUEUED\r\n"))
        return
    }


	//and then getting this command to execute it based on switch case 
	resp := executeCommand(conn, command, splitted)
	if resp != "" {
		conn.Write([]byte(resp))
	}
   
}








func executeCommand(conn net.Conn, command string, splitted []string) string {
	switch command {
	case "PING":
		return handlePING(splitted)
	case "ECHO":
		return handleECHO(splitted)
	case "SET":
		return handleSET(splitted)
	case "GET":
		return handleGET(splitted)
	case "RPUSH":
		return handleRPUSH(splitted)
	case "LPUSH":
		return handleLPUSH(splitted)
	case "LRANGE":
		return handleLRANGE(splitted)
	case "LLEN":
		return handleLLEN(splitted)
	case "LPOP":
		return handleLPOP(splitted)
	case "BLPOP":
		handleBLPOP(conn, splitted)
		return ""
	case "TYPE":
		return handleTYPE(splitted)
	case "XADD":
		return handleXADD(splitted)
	case "XRANGE":
		return handleXRANGE(splitted)
	case "XREAD":
		handleXREAD(conn, splitted)
		return ""
	case "INCR":
		return handleINCR(splitted)
	case "MULTI":
		return handleMULTI(conn)
	case "EXEC":
		handleEXEC(conn, splitted)
		return ""
	case "DISCARD":
		return handleDISCARD(conn)
    case "WATCH":
	    return handleWATCH(conn, splitted)
	case "UNWATCH":
	    return handleUNWATCH(conn)
	case "INFO":
     	return handleINFO(splitted)
	case "REPLCONF":
       return handleREPLCONF(splitted)
	case "PSYNC":
       handlePSYNC(conn , splitted)
	   return ""
	default:
		return fmt.Sprintf("-ERR unknown command '%s'\r\n", command)
	}
}