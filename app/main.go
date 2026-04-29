package main

import (
	"fmt"
	"net"
	"os"
	"strings"
)

func main() {
	fmt.Println("Logs from your program will appear here!")
	
	// default port
    port := "6379"
    replicaOf := ""

	//now cause the leader-follower pattern we will need to see if the --port flag passed or no
	//and here we will start from the 1 cause index 0 always have the program name itself
	//and casue the flag option its place not fixed in the next index so we need to loop over all args 
	 for i := 1; i < len(os.Args); i++ {
        if os.Args[i] == "--port" && i+1 < len(os.Args) {
            port = os.Args[i+1]
			//just update the port and continue getting other options values 
            //break
        }
		if os.Args[i] == "--replicaof" && i+1 < len(os.Args) {
		replicaOf = os.Args[i+1]
     	}
    }


	//and then update the server config file information 
	if replicaOf != "" {//just double check
	serverConfig.role = "slave"
    serverConfig.replicaOf = replicaOf
    replication.startReplicaHandshake(replicaOf)
    } else {
	serverConfig.role = "master"
    }



    //and just here update rather than putting the direct port directly no use the one the client send
	//l, err := net.Listen("tcp", "0.0.0.0:6379")
	 l, err := net.Listen("tcp", "0.0.0.0:"+port)

	if err != nil {
	 fmt.Println("failed to bind to port", port, err.Error())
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