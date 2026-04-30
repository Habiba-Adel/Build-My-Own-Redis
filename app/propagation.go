package main


import "fmt"

//now this file the first stage on it is the flow until now is
/*
now the replica and master connected and the master add the replica as one of its replicas
and the replica getten snapshot of the data that the master was having in the psync when we sending an empty rdp
now any written command that will change the data sending ti the master the master need to send it too the replicas to notify them that there is data changed
so they change the snapshot they have so the data still consistent


*/

//but just first we need to reformat the things we play on it to its original resp format 
func encodeRESPArray(parts []string) string {
    resp := fmt.Sprintf("*%d\r\n", len(parts))
    for _, part := range parts {
        resp += fmt.Sprintf("$%d\r\n%s\r\n", len(part), part)
    }
    return resp
}





func propagateToReplicas(command []string) {
    replicasMu.Lock()
    defer replicasMu.Unlock()

    resp := encodeRESPArray(command)

    for _, replica := range replicas {
        replica.Write([]byte(resp))
    }
}