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


	//here rather than going to edit in each handler function the cleanest way is to write and check about it here
	//propagate write commands to replicas and cause the code is shared and will be passed through the master and replica so the replica will no found in the replications so 
	//it is out
    if writeCommands[command] {
        var args []string
        args = append(args, command)
        for i := 4; i < len(splitted); i += 2 {
            if splitted[i] != "" {
                args = append(args, splitted[i])
            }
        }
		//appending the format and then sending it back into the function that replicate to all the replicas of the master
        propagateToReplicas(args)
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


//now after the command executed we need to check if the command is written or no cause if it is written and change on the data so we will need to
//propogate it into the other replicase
