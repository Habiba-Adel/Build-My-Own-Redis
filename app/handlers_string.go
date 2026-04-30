package main

import (
	"fmt"
	"strconv"
	"strings"
	"time"
	"net"
	"encoding/base64"
)

func handlePING(splitted []string) string {
	return "+PONG\r\n"
}




func handleECHO( splitted []string) string {
	echoMessage := splitted[4]
	return fmt.Sprintf("$%d\r\n%s\r\n", len(echoMessage), echoMessage)
}




func handleSET(splitted []string) string {
	mu.Lock()
	defer mu.Unlock()
	
	key := splitted[4]
	value := splitted[6]

	keyVersions[key]++
	
	if len(splitted) > 8 && strings.ToUpper(splitted[8]) == "PX" {
		expireSeconds := splitted[10]
		expireSecondsInt, err := strconv.Atoi(expireSeconds)
		if err != nil {
			fmt.Println("invalid expire time:", err)
		}
		settedValue := time.Now().Add(time.Duration(expireSecondsInt) * time.Millisecond)
		db[key] = ValueType{keyType: "string", valueexpire: ValueWithExpire{value: value, expireTime: settedValue}}
	} else {
		db[key] = ValueType{keyType: "string", valueexpire: ValueWithExpire{value: value, expireTime: time.Time{}}}
	}
	return "+OK\r\n"
}



func handleGET( splitted []string) string {
	key := splitted[4]

	mu.Lock()
	value, exists := db[key]
	mu.Unlock()

	
	if !exists || (!value.valueexpire.expireTime.IsZero() && time.Now().After(value.valueexpire.expireTime)) {
		return "$-1\r\n"
	} 
	
	return fmt.Sprintf("$%d\r\n%s\r\n",len(value.valueexpire.value),value.valueexpire.value)
}




func handleTYPE( splitted []string) string {
	keyName := splitted[4]
	value, existed := db[keyName]
	if !existed {
		return "+none\r\n"
	} 
	
	return fmt.Sprintf("+%s\r\n", value.keyType)
}




func handleINCR( splitted []string) string {

	//first thing just check 
	if len(splitted) < 5 {
		return "-ERR wrong number of arguments for 'incr' command\r\n"
	}


	key := splitted[4]

	mu.Lock()
	defer mu.Unlock()

	val, exists := db[key]
	var current int

	if !exists {
		//cause if it is not existed we will put its value as 1 
		current = 0
	} else {
		// check type cause if it is streams or list just bye bye
		if val.keyType != "string" {
			return "-ERR WRONGTYPE Operation against a key holding the wrong kind of value\r\n"
		}
		// Check expiration
		if !val.valueexpire.expireTime.IsZero() && time.Now().After(val.valueexpire.expireTime) {
			// Key expired, treat as non-existent
			current = 0
		} else {
			// Parse current value as integer cause redis is storing the numbers as strings
			var err error
			current, err = strconv.Atoi(val.valueexpire.value)
			if err != nil {
				return "-ERR value is not an integer or out of range\r\n"
			}
		}
	}

	// now just we need to increment
	current++
	//and then converting it back into string
	newValue := strconv.Itoa(current)

	keyVersions[key]++


	// Store back 
	db[key] = ValueType{
		keyType:     "string",
		valueexpire: ValueWithExpire{value: newValue, expireTime: time.Time{}},
	}

	// and here we return the updated current value
	return fmt.Sprintf(":%d\r\n", current)
}



func handleINFO(splitted []string) string {

	if len(splitted) >= 3 {
		section := ""
		if len(splitted) >= 5 {
			section = strings.ToLower(splitted[4])
		}

		if section == "replication" {
			info := fmt.Sprintf(
			"role:%s\r\nmaster_replid:%s\r\nmaster_repl_offset:%d\r\n",
			serverConfig.role,
			serverConfig.masterReplID,
			serverConfig.masterReplOffset,
		)

		return fmt.Sprintf("$%d\r\n%s\r\n", len(info), info)
			
			//we need to send the pattern too after sending the data \r\n
		}
	}

	return "$0\r\n\r\n"
}


//this the replica sending it twice with different arguments in the step 2 of the handshake
func handleREPLCONF(splitted []string) string {
    return "+OK\r\n"
}



func sendEmptyRDB(conn net.Conn) {
	//this is just for now empty rdb file
    rdbBase64 := "UkVESVMwMDEx+glyZWRpcy12ZXIFNy4yLjD6CnJlZGlzLWJpdHPAQPoFY3RpbWXCbQi8ZfoIdXNlZC1tZW3CsMQQAPoIYW9mLWJhc2XAAP/wbjv+wP9aog=="

	//convert the data that we have in the memory to binary to send it 
    data, err := base64.StdEncoding.DecodeString(rdbBase64)
    if err != nil {
        fmt.Println("decode error:", err)
        return
    }

    // send length
    header := fmt.Sprintf("$%d\r\n", len(data))
    conn.Write([]byte(header))

    // send binary data
    conn.Write(data)
}


func handlePSYNC(conn net.Conn , splitted []string)  {


	//here when the replica sends psync ? -1 it tells the master that it doesnot have any data send to me snapshot of your current data as rdb file and the master understand that there is required full sync
    response := fmt.Sprintf("+FULLRESYNC %s 0\r\n", serverConfig.masterReplID)
    conn.Write([]byte(response))

    sendEmptyRDB(conn)



	//here any connection recieve to here it means it is replica want to connect to the master 
	//so here cause this is the last step in the handshake so we will need to add this replica as one of the master replicas in the shared respurce we define it
	replicasMu.Lock()
    replicas = append(replicas, conn)
    replicasMu.Unlock()


}