package main

import (
    "net"
    "strings"
)


func startReplicaHandshake(replicaOf string) {
	//casue the one who will start must be slave not master 
    if serverConfig.role != "slave" {
        return
    }

	//just divide the replicaod cause it include "localhost 6397 " for example
    parts := strings.Split(replicaOf, " ")
    host := parts[0]
    port := parts[1]

	//starting connection with the master so the replic here becoming as client in master
    conn, _ := net.Dial("tcp", host+":"+port)

	//and then sending ping 
    conn.Write([]byte("*1\r\n$4\r\nPING\r\n"))
}