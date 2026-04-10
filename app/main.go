package main

import (
	"fmt"
	"net"
	"os"
	"strings"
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
	fmt.Println("failed to bind to port 6379",err.Error())
	os.Exit(1)
}

//and the accept here meaning i accpet this active cconnection from the client so i can easily see the content of this connection
// conn,err :=l.Accept()
// if err !=nil {
// 	fmt.Println("error accepting connection : ",err.Error())
// 	os.Exit(1)
// }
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
//6-now in the previous line we tell all persons that we accept any requests so each time there is request coming will enter this loop and we will make to it its own conn
for{
conn,err :=l.Accept()
if err !=nil {
fmt.Println("error accepting connection : ",err.Error())
os.Exit(1)
}
//6-and then i will put the coming next code into go function to enable it to be working parallism until getting and accepting another connection
//6- there is a note here that now each conn can send multiple commands so inside this function too we need to make for loop infinite 
go func(conn net.Conn){
//5-first thing we need to read first what the client send and here in the reading we will read data so we will need to store it here coming the need to make buffer array of bytes its size 1024 to stote the coming data on it to using it later
for{
// conn.Read(make([]byte,1024))
//7- here we will need the sent data so we need to store it in its seperate variable to can access it
buf := make([]byte,1024)//buffer to store on it the coming data
n,err := conn.Read(buf)//then read from the connection and load it into the buffer and n here is the size of bytes was sent
if err != nil {//just small checking there there is nothing wrong happened
	fmt.Println("error reading data from connection : ",err.Error())
	os.Exit(1)
}
//7- now the coming data is array of byes but we want it as string to can split it later so lets first convert from bytes into string
asString:= string(buf[:n])
fmt.Println("data coming from client : ",asString)
//7- then now the coming data will be in like this format *2\r\n$4\r\nECHO\r\n$3\r\nhey\r\n and there is here a pattern which is \r\n so we will split by using it
splitted := strings.Split(asString,"\r\n")
//7- now the index 0 is the number of arguments was sent in this command and then the last one is the index 1 is the size of the first argument and then index 2 is the argument which is the command itself and so on
//7- but first to make the things more professional i still needing to check what is the command 
if(splitted[2]=="PING"){
//7- so here we will send normally the encoded pong response
//and then after reading whatever the sending command in this connection we will send back the pong

b:=[]byte("+PONG\r\n")
conn.Write(b)
} else if (splitted[2]=="ECHO"){
//7- here we will take normally the sent message and make it encoded and that by adding the already defined pattern into this message and sending it back
echoMessage:= splitted[4]
b:=[]byte(fmt.Sprintf("$%d\r\n%s\r\n",len(echoMessage),echoMessage))
conn.Write(b)
}

}
}(conn)

}



}
