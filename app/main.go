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

		routeCommand(conn,command ,splitted)
		
		
	}//end of the for loop of the client

}//end of the function