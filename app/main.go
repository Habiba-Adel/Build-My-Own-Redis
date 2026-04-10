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
	// // You can use print statements as follows for debugging, they'll be visible when running tests.
 fmt.Println("Logs from your program will appear here!")

//now the second stage is to make RESPOND TO PING 
//lets first think about steps and break down them to can start thinking about how we can implement it
l,err := net.Listen("tcp","0.0.0.0:6379")//IN ALL GO STANDARD LIBRARY THE FIRST CHARACTER IS UPPER CASE
if err != nil {
	fmt.Println("failed to bind to port 6379")
	os.Exit(1)
}

//and the accept here meaning i accpet this active cconnection from the client so i can easily see the content of this connection
conn,err :=l.Accept()
if err !=nil {
	fmt.Println("error accepting connection : ",err.Error())
	os.Exit(1)
}
//we do not need to read the incomming command too cause we will not use it here
//hardcode a +PONG\r\n response, regardless of the incoming command this is the required task so we will not check about the command now in all cases we will send it back
// we will need to prepare the response and cause we will send it in the netowrk so we will not send it as string object
//so we will need to make serilization according to the application protocol we define it togather which is the RESP here 

/*
serlization here : convert from objects into bytes to can send the data in the network 
and the deserlization is the vice versa and here casue as server we will send so we need to make SERLIZATION
*/
//and then the last thing we will send this encoded message as stream of bits according this connection

//first we will need to convert from the string we have into bytes cause write function accept bytes only

//here we just need to make loop to keep getting commands from the same connection and all of them will be answered by the same result
for{
//first thing we need to read first what the client send 
conn.Read(make([]byte,1024))
//and then after reading whatever teh sending command in this connection we will send back the pong
b:=[]byte("+PONG\r\n")
conn.Write(b)
}
}
