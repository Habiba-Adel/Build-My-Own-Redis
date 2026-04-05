package main

import (
	"fmt"
	"net"
	"os"
)

// Ensures gofmt doesn't remove the "net" and "os" imports in stage 1 (feel free to remove this!)
var _ = net.Listen
var _ = os.Exit

func main() {
	// You can use print statements as follows for debugging, they'll be visible when running tests.
	fmt.Println("Logs from your program will appear here!")

	// Uncomment the code below to pass the first stage
	//
	l, err := net.Listen("tcp", "0.0.0.0:6379")//the listen will create the socket and making bbind (which is define the ip+port of the socket) and then listen
	if err != nil {
		//and if there is error happened here it may be cause of problem in the network/port is used in another thing
		fmt.Println("Failed to bind to port 6379")
		os.Exit(1)
	}
	//and then here i tell everyone that i am waiting connections 
	_, err = l.Accept()
	if err != nil {
		fmt.Println("Error accepting connection: ", err.Error())
		os.Exit(1)
	}
}
