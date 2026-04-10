package main

import (
	"fmt"
	"net"
	"os"
	"strings"
	"sync"
	"time"
	"strconv"
	
)

//----------------- all defined structs -----------------------
type ValueWithExpire struct {
	value string
	expireTime time.Time
}


//this struct will be having all value types the glocal database hash map may have
type ValueType struct {
//but how we will know which type this value is ? we understand that both existed but just checking if one of them not null so it is not really good logic which will make us define just sring to store on it the key type

keyType string//this is to know which type this value is
valueexpire ValueWithExpire//this is for the simple string type
listValue []string//this is for the lists
//here we can add more types like set and hash and so on 
}



//----------------- all global variables -----------------------
// Ensures gofmt doesn't remove the "net" and "os" imports in stage 1 (feel free to remove this!)
var _ = net.Listen
var _ = os.Exit




//----------------- all defined functions -----------------------
// func RESP_parser(buf []byte) (string [], error) {
// 	// This is a very basic RESP parser that only handles simple commands like PING and ECHO.
// 	// It assumes the input is well-formed and does not handle all edge cases or RESP types.
// 	parts := strings.Split(string(buf), "\r\n")
// 	if len(parts) < 3 {
// 		return []string{}, fmt.Errorf("invalid RESP format")
// 	}
// 	command := strings.ToUpper(parts[2])
// 	return []string{command}, nil
// }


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

//8- we need to define the database in global to the server not in each client request and do not forget to make the muteux 
//9-now there is option in set to sore for each key the expire time to it so i need to store it with the value too which will make the key string and the value pair the first is the value andd the second is the expire time
db := make(map[string]ValueType)//here we define the shared resource

//now lets define the mutex that will protect this shared resource
var mu sync.Mutex

for {
conn,err :=l.Accept()
if err !=nil {
fmt.Println("error accepting connection : ",err.Error())
os.Exit(1)
}
//6-and then i will put the coming next code into go function to enable it to be working parallism until getting and accepting another connection
//6- there is a note here that now each conn can send multiple commands so inside this function too we need to make for loop infinite 
go func(conn net.Conn){
//5-first thing we need to read first what the client send and here in the reading we will read data so we will need to store it here coming the need to make buffer array of bytes its size 1024 to stote the coming data on it to using it later
for {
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

command:= splitted[2]
command= strings.ToUpper(command)//and that all redis commands is case insensitive so we need to  handle it

if(command=="PING") {
//7- so here we will send normally the encoded pong response
//and then after reading whatever the sending command in this connection we will send back the pong
b:=[]byte("+PONG\r\n")
conn.Write(b)

} else if (command=="ECHO") {
//7- here we will take normally the sent message and make it encoded and that by adding the already defined pattern into this message and sending it back
echoMessage:= splitted[4]
b:=[]byte(fmt.Sprintf("$%d\r\n%s\r\n",len(echoMessage),echoMessage))
conn.Write(b)
} else if (command=="SET") {
	//8- here we will take the key value and will need to stote it in the map and then return ok in encoded way
	//here we will need to lock and unlock
	mu.Lock()
	key:= splitted[4]
	value:= splitted[6]
	//9- now we need to check if there is expire time option included or no and it is also case insensitive so we will need to check it in upper case
	if len(splitted)>8 && strings.ToUpper(splitted[8])=="PX" {
        expireSeconds :=splitted[10]//cause in px option it is already sent it in milliseonds 
		expireSecondsInt, err := strconv.Atoi(expireSeconds)
		if err != nil {
			fmt.Println("invalid expire time:", err)
		}
		settedValue:=time.Now().Add(time.Duration(expireSecondsInt) * time.Millisecond)
		db[key]=ValueType{keyType:"string",valueexpire:ValueWithExpire{value:value,expireTime:settedValue}}
	    mu.Unlock()

		} else {
     db[key]=ValueType{keyType:"string",valueexpire:ValueWithExpire{value:value,expireTime:time.Time{}}}//here we will store the value without expire time in the map which is 0 value
	 mu.Unlock()
	}
		conn.Write([]byte("+OK\r\n"))

} else if (command=="GET") {
//here we just will access the key and getting the value but there is option that there is no key in this name so we will need to check
//here in get we just reading so are we need to lock the mutex here?
//the answer is yes because maybe there is another connection is writing now in the same time we want to read
mu.Lock()
key:= splitted[4]
value,exists := db[key]
mu.Unlock()
if !exists || (!value.valueexpire.expireTime.IsZero() && time.Now().After(value.valueexpire.expireTime)) {
	conn.Write([]byte("$-1\r\n"))
} else {
	//now here the checking of the expire time coming so first we need to check if it isnot equal 0 or no
	conn.Write([]byte(fmt.Sprintf("$%d\r\n%s\r\n",len(value.valueexpire.value),value.valueexpire.value)))
}

} else if (command=="RPUSH") {
//13- the new update that needed to be done here is to adding the option of when creating and appending to add muliple items rather than just one item

//11- here we just for this stage we will take list name and just one single item and if the list is not existed we create it and put the item into it and return in the end the number of items on it
listKey:= splitted[4]
// listValue:= splitted[6]
//here we will need to lock the mutex cause we will write in the map
mu.Lock()
value,exists := db[listKey]
if !exists {
	db[listKey]=ValueType{keyType:"list",listValue:[]string{}}//making empty list to it and then append on it 
	for i:=6;i<len(splitted);i+=2 {
    newItem:= splitted[i]
	db[listKey]=ValueType{keyType:"list",listValue: append(db[listKey].listValue,newItem)}
	}
	mu.Unlock()
	conn.Write([]byte(fmt.Sprintf(":%d\r\n",len(db[listKey].listValue))))		
} else {
//if it is already existed so there is 2 options that this key is existed as string valuetype for example and i want to add it again the same key but as list type
//or the second option that it is already existed so i need to add new item in the same list and return the len of the list
if value.keyType!="list" {
		mu.Unlock()
	conn.Write([]byte("-ERR wrong type of value\r\n"))	
} else {
	//the same thing will happened here is by using the for loop 
	for i:=6;i<len(splitted);i+=2 {
	newItem:= splitted[i]
	value.listValue= append(value.listValue,newItem)
	db[listKey]=value
	}
	mu.Unlock()
	conn.Write([]byte(fmt.Sprintf(":%d\r\n",len(value.listValue))))
}
}



} else if (command=="LRANGE"){
	//14- here we take in the index 6 and index 8 the start and the end of the loop that will retrieve on the key list and return each item  in between 
	//on it the return must be RESP ARRAY not just one string value and that what gives me wrong answer when submitted
var result []string
if len(splitted)<9 {
	conn.Write([]byte("*0\r\n"))
	continue
}
listKey:= splitted[4]
startIndexStr:= splitted[6]
endIndexStr:= splitted[8]
//then converting the start,end indexes from string into int to can use them as range in in the loop
startIndex, err := strconv.Atoi(startIndexStr)
if err != nil {
	conn.Write([]byte("*0\r\n"))
    continue
}
endIndex, err := strconv.Atoi(endIndexStr)
if err != nil {
	conn.Write([]byte("*0\r\n"))
    continue
}
//until now i didnot use the mutex because until now i didnot get dealing with the shared resource 
mu.Lock()
value,exists := db[listKey] // this only the part i need the mutex on it 
mu.Unlock()
if !exists {
	conn.Write([]byte("*0\r\n"))	
	continue
} else {
	if value.keyType!="list" {
		conn.Write([]byte("-ERR wrong type of value\r\n"))
		continue
	} else {
		//here we need to check the start and end indexes if they are valid or no and also if the end index is bigger than the list size or no
		listLen:= len(value.listValue)
		//just to solve the stage of listing the range but by using negative indcies we just need to apply just small formula to convert it into postivie indcies to make the rest of the code applicable
		if startIndex<0 {
			startIndex=listLen+startIndex
		}
		if endIndex<0 {
			endIndex=listLen+endIndex
		}
//as this condition must be handled when display in positive indcies the same must happened for the startindex but in the case of display in negative indcies
        if startIndex<0 {
			startIndex=0
		}
		if endIndex>=listLen {
			endIndex=listLen-1
		}
		if startIndex<0 ||endIndex<0 ||startIndex>=listLen || startIndex>endIndex {
				conn.Write([]byte("*0\r\n"))
                continue		
}
		//and then can start making the loop to retrieve 
		for i:=startIndex;i<=endIndex;i++ {
			item:= value.listValue[i]
			result= append(result,item)
		}
		//and then we need to send this result as RESP array so we will need to prepare it in the right format 
		response := fmt.Sprintf("*%d\r\n", len(result))//putting the length of the array first and then each item as normal
		for _, item := range result {
			response += fmt.Sprintf("$%d\r\n%s\r\n", len(item), item)//sprintf here for concatenating strings
		}
		conn.Write([]byte(response))
		
	}
}
} else if (command=="LPUSH") {
// we will make exactly the same thing as rpush but instead of append is to make prepend and i will make it duplicate here and will handle it by putting it in function and boolean in refactoring phase
listKey:= splitted[4]
mu.Lock()
value,exists := db[listKey]
if !exists {
	db[listKey]=ValueType{keyType:"list",listValue:[]string{}}//making empty list to it and then append on it
	for i:=6;i<len(splitted);i+=2 {
	newItem:= splitted[i]
	//here the difference in the using the append if we change the order here to put the new item first and then the list but as individuals items cause using ... that will make prepend as we want 
	db[listKey]=ValueType{keyType:"list",listValue: append([]string{newItem},db[listKey].listValue...)}//here we will make prepend by putting the new item in the first of the list and then adding the rest of the list after it 
	}
	mu.Unlock()
	conn.Write([]byte(fmt.Sprintf(":%d\r\n",len(db[listKey].listValue))))		
} else {
	if value.keyType!="list" {
		mu.Unlock()
	conn.Write([]byte("-ERR wrong type of value\r\n"))	
} else {
	//the same thing will happened here is by using the for loop 
	for i:=6;i<len(splitted);i+=2 {
	newItem:= splitted[i]
	value.listValue= append([]string{newItem},value.listValue...)//here we will make prepend by putting the new item in the first of the list and then adding the rest of the list after it
	db[listKey]=value
	}
	mu.Unlock()
	conn.Write([]byte(fmt.Sprintf(":%d\r\n",len(value.listValue))))	
}
 }
} else if (command=="LLEN") {
	//here just we will take the list key and check and return the length so easy b2a
listKey:= splitted[4]
mu.Lock()
value,exists := db[listKey]
mu.Unlock()
if !exists {
	conn.Write([]byte(":0\r\n"))
}else {
	if value.keyType!="list" {
		conn.Write([]byte("-ERR wrong type of value\r\n"))
	} else {
		conn.Write([]byte(fmt.Sprintf(":%d\r\n",len(value.listValue))))		
	}
}
} else if (command=="LPOP") {
	//here we will just remove the first item in the list of the keylist we will get if it is existed
	//now here if there is no any items after the keylist name so this code still good but it can existed just one number which means the number of items to be deleted and can be existed 2 numbers which are teh start and the end date which will lead to the same behavior as before
	listKey:= splitted[4]
	mu.Lock()
	value,exists := db[listKey]
	if !exists {
		mu.Unlock()
		conn.Write([]byte("*0\r\n"))//cause it is expected empty array not bullek string 
		continue
	} else {
		if value.keyType!="list" {
			mu.Unlock()
			conn.Write([]byte("-ERR wrong type of value\r\n"))
		} else {
			if len(value.listValue)==0 {
				mu.Unlock()
				conn.Write([]byte("*0\r\n"))
			} else {
				//here we will need to get the first item and then remove it from the list and then return it
				if len(splitted)==7 {
					//so it means the case of deleting multiple items so we will put them in array and return them 
					countToDelete, err := strconv.Atoi(splitted[6])
					if err != nil {
						mu.Unlock()
						conn.Write([]byte("-ERR invalid number of items to delete\r\n"))
						continue
					}
					if countToDelete<=0 {
						mu.Unlock()
						conn.Write([]byte("-ERR number of items to delete must be positive\r\n"))
						continue
					}
					if countToDelete>len(value.listValue) {
						countToDelete=len(value.listValue)
					}
					var deletedItems []string
					for i:=0;i<countToDelete;i++ {
						deletedItems= append(deletedItems,value.listValue[i])
					}
					value.listValue= value.listValue[countToDelete:]//removing the first n items by slicing the list from the n item to the end
					db[listKey]=value
					mu.Unlock()
					//and then we need to send this result as RESP array so we will need to prepare it in the right format 
		            response := fmt.Sprintf("*%d\r\n", len(deletedItems))//putting the length of the array first and then each item as normal
		            for _, item := range deletedItems {
			            response += fmt.Sprintf("$%d\r\n%s\r\n", len(item), item)//sprintf here for concatenating strings
		            }
		            conn.Write([]byte(response))
					continue
				} else if len(splitted)==9 {//okay there is thing here that cause an error is len is 1 based so the number must be index +1
					//so here coming the another case which have start and end index to delete them from the list 
					startIndex, err := strconv.Atoi(splitted[6])
					if err != nil {
						mu.Unlock()
						conn.Write([]byte("-ERR invalid start index\r\n"))
						continue
					}
					endIndex, err := strconv.Atoi(splitted[8])
					if err != nil {
						mu.Unlock()
						conn.Write([]byte("-ERR invalid end index\r\n"))
						continue
					}
					listLen:= len(value.listValue)
					//just to solve the stage of deleting the range but by using negative indcies we just need to apply just small formula to convert it into postivie indcies to make the rest of the code applicable
					if startIndex<0 {
						startIndex=listLen+startIndex
					}
					if endIndex<0 {
						endIndex=listLen+endIndex
					}
					//as this condition must be handled when display in positive indcies the same must happened for the startindex but in the case of display in negative indcies
					if startIndex<0 {
						startIndex=0
					}
					if endIndex>=listLen {
						endIndex=listLen-1
					}
					if startIndex<0 ||endIndex<0 ||startIndex>=listLen || startIndex>endIndex {
						mu.Unlock()
						conn.Write([]byte("*0\r\n"))
						continue		
					}
					var deletedItems []string
					for i:=startIndex;i<=endIndex;i++ {
						deletedItems= append(deletedItems,value.listValue[i])
					}
					//removing the items in the range by slicing the list from the start to the start index and then adding the rest of the list after the end index
					value.listValue= append(value.listValue[:startIndex],value.listValue[endIndex+1:]...)
					db[listKey]=value
					mu.Unlock()
					//and then we need to send this result as RESP array so we will need to prepare it in the right format 
		            response := fmt.Sprintf("*%d\r\n", len(deletedItems))//putting the length of the array first and then each item as normal
		            for _, item := range deletedItems {
			            response += fmt.Sprintf("$%d\r\n%s\r\n", len(item), item)//sprintf here for concatenating strings
		            }
		            conn.Write([]byte(response))
					continue
				}else{
                firstItem:= value.listValue[0]
				value.listValue= value.listValue[1:]//removing the first item by slicing the list from the second item to the end
				db[listKey]=value
				mu.Unlock()
				conn.Write([]byte(fmt.Sprintf("$%d\r\n%s\r\n",len(firstItem),firstItem)))	
				}
				
			}
		}	
	}	
}

}//for loop

}(conn)// go

}//for bigger for loop



}//for main method
