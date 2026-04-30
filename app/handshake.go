package main

import (
    "bufio"
    "fmt"
    "net"
    "strings"
)

func startReplicaHandshake(replicaOf string, replicaPort string) {
    if serverConfig.role != "slave" {
        return
    }
    parts := strings.Split(replicaOf, " ")
    host := parts[0]
    masterPort := parts[1]

    conn, err := net.Dial("tcp", host+":"+masterPort)
    if err != nil {
        fmt.Println("Failed to connect to master:", err)
        return
    }
    defer conn.Close()

    reader := bufio.NewReader(conn)

    // Step 1: PING and the master will respond with pong
    //here just testing the connection and the master is existed 
    conn.Write([]byte("*1\r\n$4\r\nPING\r\n"))
    resp, err := reader.ReadString('\n')
    if err != nil || !strings.HasPrefix(resp, "+PONG") {
        fmt.Println("PING handshake failed")
        return
    }

    // Step 2: REPLCONF listening-port <port>
    //and then here we need to take info about the master
    replconf1 := fmt.Sprintf("*3\r\n$8\r\nREPLCONF\r\n$14\r\nlistening-port\r\n$%d\r\n%s\r\n",
        len(replicaPort), replicaPort)
    conn.Write([]byte(replconf1))
    resp, err = reader.ReadString('\n')
    if err != nil || !strings.HasPrefix(resp, "+OK") {
        fmt.Println("REPLCONF listening-port failed")
        return
    }

    // Step 3: REPLCONF capa psync2
    conn.Write([]byte("*3\r\n$8\r\nREPLCONF\r\n$4\r\ncapa\r\n$6\r\npsync2\r\n"))
    resp, err = reader.ReadString('\n')
    if err != nil || !strings.HasPrefix(resp, "+OK") {
        fmt.Println("REPLCONF capa psync2 failed")
        return
    }

    //here in the psync in the fist time when it sends ? -1 it tells the master that it dlesnot have any data yet
    conn.Write([]byte("*3\r\n$5\r\nPSYNC\r\n$1\r\n?\r\n$2\r\n-1\r\n"))

    // (Optional) Read the master's response to keep connection clean; ignore it for now.
    // The test does not require processing it, but reading avoids potential deadlock.
    // The master will respond with something like "+FULLRESYNC <REPL_ID> 0\r\n"
    _, _ = reader.ReadString('\n')
}






// the RDB is a snapshot from the current data that redis is tore it now in the memory and then it load it and put it in file
//to can send this snapshot for the replica to become both of them sync