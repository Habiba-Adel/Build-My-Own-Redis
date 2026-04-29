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
    conn.Write([]byte("*1\r\n$4\r\nPING\r\n"))
    resp, err := reader.ReadString('\n')
    if err != nil || !strings.HasPrefix(resp, "+PONG") {
        fmt.Println("PING handshake failed")
        return
    }

    // Step 2: REPLCONF listening-port <port>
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

    // Next stage will add PSYNC
}