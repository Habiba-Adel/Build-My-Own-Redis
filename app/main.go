package main

import (
	"fmt"
	"net"
	"os"
	"strings"
)

func main() {
	fmt.Println("Logs from your program will appear here!")
	
	l, err := net.Listen("tcp", "0.0.0.0:6379")
	if err != nil {
		fmt.Println("failed to bind to port 6379", err.Error())
		os.Exit(1)
	}
	defer l.Close()
	
	for {
		conn, err := l.Accept()
		if err != nil {
			fmt.Println("error accepting connection:", err.Error())
			continue
		}
		go handleConnection(conn)
	}
}

func handleConnection(conn net.Conn) {
	defer conn.Close()
	
	for {
		buf := make([]byte, 1024)
		n, err := conn.Read(buf)
		if err != nil {
			return
		}
		
		asString := string(buf[:n])
		splitted := strings.Split(asString, "\r\n")
		
		if len(splitted) < 3 {
			continue
		}
		
		command := strings.ToUpper(splitted[2])
		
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
}