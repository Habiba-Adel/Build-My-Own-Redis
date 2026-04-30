package main

import (
    "bufio"
    "fmt"
    "net"
    "strings"
    "strconv"
    "io"
)


//this is the handshake from the prespective of the replica 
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
    //here cause we need to keep the connection still opened after that so we will here not close the connection
   // defer conn.Close()

    reader := bufio.NewReader(conn)

    // Step 1: PING and the master will respond with pong
    //here just testing the connection and the master is existed 
    conn.Write([]byte("*1\r\n$4\r\nPING\r\n"))
    resp, err := reader.ReadString('\n')
    if err != nil || !strings.HasPrefix(resp, "+PONG") {
        fmt.Println("PING handshake failed")
        //but if there is an error happened in any one of the steps so we will just close the connection
        conn.Close()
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
        conn.Close()
        return
    }

    // Step 3: REPLCONF capa psync2
    conn.Write([]byte("*3\r\n$8\r\nREPLCONF\r\n$4\r\ncapa\r\n$6\r\npsync2\r\n"))
    resp, err = reader.ReadString('\n')
    if err != nil || !strings.HasPrefix(resp, "+OK") {
        fmt.Println("REPLCONF capa psync2 failed")
        conn.Close()
        return
    }

    //here in the psync in the fist time when it sends ? -1 it tells the master that it dlesnot have any data yet
    //Step 4: PSYNC
    conn.Write([]byte("*3\r\n$5\r\nPSYNC\r\n$1\r\n?\r\n$2\r\n-1\r\n"))

   
    //now after the replica sending the last command for the master so we just need to just listen for the response of the master

    //here we need to read the sending of the response of the PSYNC that we sending
    resp, err = reader.ReadString('\n')
    if err != nil || !strings.HasPrefix(resp, "+FULLRESYNC") {
        fmt.Println("PSYNC failed")
        conn.Close()
        return
    }

    //and cause the response will include the rdb file 
    // Skip the RDB file — read $<length>\r\n then skip <length> bytes
    rdbHeader, err := reader.ReadString('\n')
    if err != nil {
        fmt.Println("Failed to read RDB header")
        conn.Close()
        return
    }
    rdbHeader = strings.TrimSpace(rdbHeader)
    if strings.HasPrefix(rdbHeader, "$") {
        rdbLen, _ := strconv.Atoi(rdbHeader[1:])
        // discard rdbLen bytes
        io.ReadFull(reader, make([]byte, rdbLen))
    }

    // now start listening for propagated commands that will come from the master in that connection cause we already done with the handshake so the coming step is to just getting the commands to processing in a goroutine
    go listenToMaster(conn, reader)

}


//now lets define the function that will listen to the master and getting the commands
func listenToMaster(conn net.Conn, reader *bufio.Reader) {
    defer conn.Close()

    for {
        // read the number of args e.g. *3
        line, err := reader.ReadString('\n')
        if err != nil {
            fmt.Println("Master connection closed:", err)
            return
        }
        line = strings.TrimSpace(line)
        if !strings.HasPrefix(line, "*") {
            continue
        }

        numArgs, _ := strconv.Atoi(line[1:])

        // build splitted array in same format your handlers expect
        // format: ["*3", "$3", "SET", "$3", "foo", "$1", "1"]
        splitted := []string{line}
        for i := 0; i < numArgs; i++ {
            // read $<len>
            lenLine, err := reader.ReadString('\n')
            if err != nil {
                return
            }
            splitted = append(splitted, strings.TrimSpace(lenLine))

            // read the actual value
            valueLine, err := reader.ReadString('\n')
            if err != nil {
                return
            }
            splitted = append(splitted, strings.TrimSpace(valueLine))
        }

        // extract command name — same index as your handlers expect
        if len(splitted) < 3 {
            continue
        }
        command := strings.ToUpper(splitted[2])

        // execute silently — no response sent back to master
        executeCommand(conn, command, splitted)
    }
}






// the RDB is a snapshot from the current data that redis is tore it now in the memory and then it load it and put it in file
//to can send this snapshot for the replica to become both of them sync