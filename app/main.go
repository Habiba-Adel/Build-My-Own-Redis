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


type StreamEntry struct {
    ID string
   // Fields map[string]string

   Fields []string

   //there is a question here about why we chaning the fields from map to list?
   //and that cause in the xrange we will need to print or return for the user the fields as the same order he entered them 
   //so the order of the insertion will be important here
}


//this struct will be having all value types the glocal database hash map may have
type ValueType struct {
//but how we will know which type this value is ? we understand that both existed but just checking if one of them not null so it is not really good logic which will make us define just sring to store on it the key type

keyType string//this is to know which type this value is
valueexpire ValueWithExpire//this is for the simple string type
listValue []string//this is for the lists
//here we can add more types like set and hash and so on 
 streamValue []StreamEntry //and we need a list cause the stream is subset of strema entries and it is list cause we need the order and that cause the order is the main thing in the streams 
}



//----------------- all global variables -----------------------
// Ensures gofmt doesn't remove the "net" and "os" imports in stage 1 (feel free to remove this!)
var _ = net.Listen
var _ = os.Exit

//this cause we will use it in the streaming to save the last seq number to make the operation more easier and faster
//and we make it map of map cause for each stream for each timestamp we have its own sequence numbers 
var streamSeq = make(map[string]map[int]int)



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








//--------------------------------------------------- MAIN FUNCTION

func main() {
	// // You can use print statements as follows for debugging, they'll be visible when running tests.
fmt.Println("Logs from your program will appear here!")

//now the second stage is to make RESPOND TO PING 
//lets first think about steps and break down them to can start thinking about how we can implement it
l,err := net.Listen("tcp","0.0.0.0:6379")//IN ALL GO STANDARD LIBRARY THE FIRST CHARACTER IS UPPER CASE
if err != nil {
	fmt.Println("failed to bind to port 6379",err.Error())
	//os.Exit(1)
	return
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


//---------------------------------------------------------RESOURCES USED -----------------------------------------------------------------------------------------------------

//this db will store inside it the streams too 
db := make(map[string]ValueType)//here we define the shared resource
waiters := make(map[string][]chan string)//here each listkey will storing on it channel for all clients that are waiting to be notified on it to can take an action specially the clients that are bocking to get item to delete it 
type StreamWaitResult struct {
    key   string
    entry StreamEntry
}

streamWaiters := make(map[string][]chan StreamWaitResult)


//now lets define the mutex that will protect this shared resource
var mu sync.Mutex

//---------------------STARTING THE SERVER AND ACCEPTING THE CONNECTIONS ----------------------------------------------------------
for {
conn,err :=l.Accept()
if err !=nil {
fmt.Println("error accepting connection : ",err.Error())
os.Exit(1)
}
//6-and then i will put the coming next code into go function to enable it to be working parallism until getting and accepting another connection
//6- there is a note here that now each conn can send multiple commands so inside this function too we need to make for loop infinite 
go func(conn net.Conn){//there is a note here that the goroutine is made based on the connection so each connection will have its own gouroutine so there is no need to make more than one goroutine in blocking cases 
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


//-----------------------COMMANDS HANDLING -----------------------------------------------------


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

//NOT EXISTED BRANCH 

if !exists {
	db[listKey]=ValueType{keyType:"list",listValue:[]string{}}//making empty list to it and then append on it 
	currentSize := len(db[listKey].listValue)
	for i:=6;i<len(splitted);i+=2 {
    newItem:= splitted[i]
	if len(waiters[listKey])>0 {//so just notify him
		ch := waiters[listKey][0]//get the longest one first 
		waiters[listKey]= waiters[listKey][1:]//and then remove it from the waiters list
		ch<- newItem//and then send the new item to it to can unblock and send it to the client 
	} else {
		//if there is no waiters so i will add the new item normally into the list
       	db[listKey]=ValueType{keyType:"list",listValue: append(db[listKey].listValue,newItem)}
	}
	}
	mu.Unlock()
	itemsInCommand := (len(splitted) - 6) / 2
	conn.Write([]byte(fmt.Sprintf(":%d\r\n",itemsInCommand+currentSize)))		
} else {
//if it is already existed so there is 2 options that this key is existed as string valuetype for example and i want to add it again the same key but as list type
//or the second option that it is already existed so i need to add new item in the same list and return the len of the list

//EXISTED BRANCH 

if value.keyType!="list" {
		mu.Unlock()
	conn.Write([]byte("-ERR wrong type of value\r\n"))	
} else {
	//the same thing will happened here is by using the for loop 
	currentSize := len(db[listKey].listValue)
	for i:=6;i<len(splitted);i+=2 {
	newItem:= splitted[i]
	if len(waiters[listKey])>0 {//so just notify him
		ch := waiters[listKey][0]//get the longest one first 
		waiters[listKey]= waiters[listKey][1:]//and then remove it from the waiters list
		ch<- newItem//and then send the new item to it to can unblock and send it to the client 
	} else {
		//if there is no waiters so i will add the new item normally into the list
       	db[listKey]=ValueType{keyType:"list",listValue: append(db[listKey].listValue,newItem)}
	}
	}
	mu.Unlock()
	itemsInCommand := (len(splitted) - 6) / 2
conn.Write([]byte(fmt.Sprintf(":%d\r\n", itemsInCommand+currentSize)))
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
//here we just need to add on it and on the rpush the option checking if there is waiters on this list after we already add the new item to notify them 

listKey:= splitted[4]
mu.Lock()
value,exists := db[listKey]

//NOT EXISTED BRANCH 
if !exists {
	db[listKey]=ValueType{keyType:"list",listValue:[]string{}}//making empty list to it and then append on it
	currentSize := len(db[listKey].listValue)
	for i:=6;i<len(splitted);i+=2 {
	newItem:= splitted[i]
	//here the difference in the using the append if we change the order here to put the new item first and then the list but as individuals items cause using ... that will make prepend as we want 
	if len(waiters[listKey])>0 {//so just notify him
		ch := waiters[listKey][0]//get the longest one first 
		waiters[listKey]= waiters[listKey][1:]//and then remove it from the waiters list
		ch<- newItem//and then send the new item to it to can unblock and send it to the client 
	} else {
	db[listKey]=ValueType{keyType:"list",listValue: append([]string{newItem},db[listKey].listValue...)}//here we will make prepend by putting the new item in the first of the list and then adding the rest of the list after it 

	}
}
	mu.Unlock()
	itemsInCommand := (len(splitted) - 6) / 2
	conn.Write([]byte(fmt.Sprintf(":%d\r\n",itemsInCommand+currentSize)))		
} else {
	
	//EXISTED BRANCH 
	if value.keyType!="list" {
		mu.Unlock()
	conn.Write([]byte("-ERR wrong type of value\r\n"))	
} else {
	//the same thing will happened here is by using the for loop 
	currentSize := len(db[listKey].listValue)
	for i:=6;i<len(splitted);i+=2 {
	newItem:= splitted[i]
	if len(waiters[listKey])>0 {//so just notify him
		ch := waiters[listKey][0]//get the longest one first 
		waiters[listKey]= waiters[listKey][1:]//and then remove it from the waiters list
		ch<- newItem//and then send the new item to it to can unblock and send it to the client 
	} else {
	db[listKey]=ValueType{keyType:"list",listValue: append([]string{newItem},db[listKey].listValue...)}//here we will make prepend by putting the new item in the first of the list and then adding the rest of the list after it 

	}
	}
	mu.Unlock()
	itemsInCommand := (len(splitted) - 6) / 2
conn.Write([]byte(fmt.Sprintf(":%d\r\n",itemsInCommand+currentSize)))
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
	//يتم غباء مره اخري و القعده في ايرور نص ساعه عشان قريت حاجه غلط
listKey:= splitted[4]
mu.Lock()
value,exists := db[listKey]
if !exists {
	mu.Unlock()
	conn.Write([]byte("$-1\r\n"))
} else {
	if value.keyType!="list" {
		mu.Unlock()
		conn.Write([]byte("-ERR wrong type of value\r\n"))
	} else {
		if len(value.listValue)==0 {
			mu.Unlock()
			conn.Write([]byte("$-1\r\n"))
		}
		//here there is just 2 cases in the lpop that having count or without and the count will be default =1
		count:=1
		if len(splitted)>6 {
			countStr:= splitted[6]
			countInt, err := strconv.Atoi(countStr)
			if err != nil {
				mu.Unlock()
				conn.Write([]byte("$-1\r\n"))
				continue
			}
			count=countInt
		}
		if count ==1 {
			removedItem:= value.listValue[0]//here we will take the first item in the list and add it to the removed items list
			value.listValue= value.listValue[1:]//here we will remove the first item from the list by taking the sublist from the index 1 to the end of the list
			db[listKey]=value//and then we will update the value in the map after removing the item
			mu.Unlock()
			conn.Write([]byte(fmt.Sprintf("$%d\r\n%s\r\n",len(removedItem),removedItem)))
			continue
		}
		//and then we will need to check if the count is bigger than the list size or no
		if count>len(value.listValue) {
			count=len(value.listValue)
		}
		//and then we will need to make the loop to remove the items and return them 
		var removedItems []string
		for i:=0;i<count;i++ {
			removedItems= append(removedItems,value.listValue[0])//here we will take the first item in the list and add it to the removed items list
			value.listValue= value.listValue[1:]//here we will remove the first item from the list by taking the sublist from the index 1 to the end of the list
		}
		db[listKey]=value//and then we will update the value in the map after removing the items
		mu.Unlock()
		//and then we need to send this removed items as RESP array so we will need to prepare it in the right format 
		response := fmt.Sprintf("*%d\r\n", len(removedItems))//putting the length of the array first and then each item as normal
		for _, item := range removedItems {
			response += fmt.Sprintf("$%d\r\n%s\r\n", len(item), item)//sprintf here for concatenating strings
		}
		conn.Write([]byte(response))
	}	
}

	
} else if (command=="BLPOP") {
	//its main goal is to block the connection until the item become availabe to can pop it
	//and it is another blocking variant from the LPOP command
	//it has 2 conditions in the first case of the list is empty will block until there is item in the list to delete it or until there is time reached so we stop blocking
	//and the return is RESP array that contains 2 items the list key and the removed item 
	//if the timeout was reached we return null array 
	//what about if there is more than one client blocking for the same list? in this case the server responds into the longest client 
	//the first stage on it the timeout will always =0 and that means it will waiting and blocking forever until  there is item is pushed

	//here it is just deleting it from the channel and sending it back to the client

	//here more than one client will need to communicate with each other to know if i need to make action or no so we need to use channels here 
listKey:= splitted[4]
timeoutSeconds:=0.0 //and the timeout here is the number of seconds 
if len(splitted)>6 {
	timeoutStr:= splitted[6]
timeoutFloat, err := strconv.ParseFloat(timeoutStr, 64)
	if err != nil {
		conn.Write([]byte("*-1\r\n"))
		continue
	}
	timeoutSeconds=timeoutFloat
}
mu.Lock()
value,exists := db[listKey]
if !exists || len(value.listValue)==0 {
	//here if the list not existed or there is no item come yet so we have 2 options waiting forever and that will happened if timeout =0 or just waiting until the time reached and that will happened if the timeout = number
	       ch := make(chan string)
			waiters[listKey]= append(waiters[listKey],ch)
mu.Unlock()
			if (timeoutSeconds==0){
				removedItem := <-ch
				conn.Write([]byte(fmt.Sprintf("*2\r\n$%d\r\n%s\r\n$%d\r\n%s\r\n",len(listKey),listKey,len(removedItem),removedItem)))
			}else {
			select {//here is just checking about if there is timeout number so i will need to make select case and the select case is happened and executed just once and that deponds on which one is coming first so if there is value coming first it will enter in the first case if there is the timeout is exceeded so we will just return -1
			case removedItem := <-ch:
				conn.Write([]byte(fmt.Sprintf("*2\r\n$%d\r\n%s\r\n$%d\r\n%s\r\n",len(listKey),listKey,len(removedItem),removedItem)))
            case <-time.After(time.Duration(timeoutSeconds * float64(time.Second))):
				//here in this case when the timeout is done we need to remove this waiter from the waiters 
			     mu.Lock()
                  // remove this channel from waiters[listKey]
                 chans := waiters[listKey]
                 for i, c := range chans {
                 if c == ch {
                 waiters[listKey] = append(chans[:i], chans[i+1:]...)
                 break
				 }
        }
		mu.Unlock()
   				conn.Write([]byte("*-1\r\n"))

	}
			}
		} else {
	if value.keyType!="list" {
		mu.Unlock()
		conn.Write([]byte("-ERR wrong type of value\r\n"))
		continue
	} else {
		if len(value.listValue)>0 {//no need for add it as waiter 
			removedItem:= value.listValue[0]//here we will take the first item in the list and add it to the removed items list
			value.listValue= value.listValue[1:]//here we will remove the first item from the list by taking the sublist from the index 1 to the end of the list
			db[listKey]=value//and then we will update the value in the map after removing the item
			mu.Unlock()
			conn.Write([]byte(fmt.Sprintf("*2\r\n$%d\r\n%s\r\n$%d\r\n%s\r\n",len(listKey),listKey,len(removedItem),removedItem)))
			continue
		} 
	}

}
} else if (command =="TYPE"){
	//this command is just taking the key name and we need to return the type of the value that this key stored
	//the index 4 hasing the key name that we will need to check about it 
	//thats only all what we need to know
	keyName:=splitted[4]
	value,existed := db[keyName]
	if !existed {
		//we will need to return none
		conn.Write([]byte("+none\r\n"))
	} else{
		//so we will just need to return that its type is string 
		//and that until now without checking the real data type
		conn.Write([]byte(fmt.Sprintf("+%s\r\n", value.keyType)))
	}
} else if (command =="XADD"){


//  fmt.Printf("DEBUG splitted: %v\n", splitted[:12])  // Print first 12 elements
//     fmt.Printf("DEBUG streamKey(splitted[4]): '%s'\n", splitted[4])
//     fmt.Printf("DEBUG streamKey(splitted[5]): '%s'\n", splitted[5])
//     fmt.Printf("DEBUG entryId(splitted[6]): '%s'\n", splitted[6])
//     fmt.Printf("DEBUG entryId(splitted[7]): '%s'\n", splitted[7])


	//we append the new stream entry into the end of hte list 
	//and if we want to add entry to not existed stream we will need to create it first auto
	streamKey :=splitted[4]
	entryId :=splitted[6]
	var ms, seq int


	// HANDLING THE FULLY AUTO GENERATED ENTRY ID
	if entryId == "*" {
    ms = int(time.Now().UnixMilli())
    if _, ok := streamSeq[streamKey]; !ok {
        streamSeq[streamKey] = make(map[int]int)
    }
    lastSeq, exists := streamSeq[streamKey][ms]
    if !exists {
        seq = 0
    } else {
        seq = lastSeq + 1
    }
    streamSeq[streamKey][ms] = seq
    entryId = fmt.Sprintf("%d-%d", ms, seq)
    } else {

//-------------------------------- validation logic for id first before the add logic ----------------------------
	//the enrty id need to be valid so lets play with it to check
	//there is an info that each id containing MILLISECONDS - SEQUENCE NUMBER and it is standard format 
	
	parts := strings.Split(entryId, "-")
	if len(parts) != 2 {
		conn.Write([]byte("-ERR invalid stream ID format\r\n"))
		continue
	}

	msStr := parts[0]
	seqStr := parts[1]

	var err error
	ms, err = strconv.Atoi(msStr)
	if err != nil {
		conn.Write([]byte("-ERR invalid stream ID\r\n"))
		continue
	}

	//now what about if the user wants enter to me number-* so we need to generate the seq number so lets
	if seqStr == "*" {

		//first we need to check if the stream key existed or no and if not make one for it
        if _, ok := streamSeq[streamKey]; !ok {
            streamSeq[streamKey] = make(map[int]int)
        }

		//then accessing the last seq entering for this milleseconds for this stream key
        lastSeq, exists := streamSeq[streamKey][ms]
        if !exists {
            if ms == 0 {
                seq = 1 // special case
            } else {
				//when the milleseconds is already existed and not 0 so we can start with 0 in the seq
                seq = 0 // normal case
            }
        } else {
            seq = lastSeq + 1
        }

        streamSeq[streamKey][ms] = seq
        entryId = fmt.Sprintf("%d-%d", ms, seq)

    } else {
		//just the normal case 
        seq, err = strconv.Atoi(seqStr)
        if err != nil {
            conn.Write([]byte("-ERR invalid stream ID\r\n"))
            continue
        }
    }

  // validate that 0-0 is not allowed
    if ms == 0 && seq == 0 {
        conn.Write([]byte("-ERR The ID specified in XADD must be greater than 0-0\r\n"))
        continue
    }


    }

	
	//now we need to catch the last entry in the strwam list

	var fields []string
    for i := 8; i < len(splitted)-1; i += 2 {  // i = field key index
    fieldKey := splitted[i]
    if i+1 < len(splitted) {
        fieldValueIndex := i + 1 
        if fieldValueIndex+1 < len(splitted) && fieldKey != "" && splitted[fieldValueIndex+1] != "" {
            fields = append(fields, fieldKey, splitted[fieldValueIndex+1])  
        }
    }
}


	//prepare the new entry and making it
	newEntry := StreamEntry{
		ID: entryId,
		Fields: fields,
	}

	//first thing we will check if the streamkey existed or no cause if it is no so we will need to make new stream before continue
	//so making new entry in the db and make its type is stream
	//and cause we will dealing with the db which is the shared resource so we will need to lock the lock
	
	mu.Lock()
	value, exists := db[streamKey]

	if !exists {
		db[streamKey] = ValueType{
			keyType: "stream",
			streamValue: []StreamEntry{newEntry},
		}
		mu.Unlock()
	} else {
		//if the same keyname existed we also need to cehck cause this name maybe for another dataype not the stream
		if value.keyType != "stream" {
			mu.Unlock()
			conn.Write([]byte("-ERR wrong type of value\r\n"))
			continue
		}

		//before we just appending it directly we need to get the last entry and check its id aganist the new one cause this ids important in the ordder of the entries too
		//and the stream can be existed but there is no entries on it yet so we need to check
		if len(value.streamValue) > 0 {
    last := value.streamValue[len(value.streamValue)-1]

    lastParts := strings.Split(last.ID, "-")
    lastMs, _ := strconv.Atoi(lastParts[0])
    lastSeq, _ := strconv.Atoi(lastParts[1])

    if ms < lastMs || (ms == lastMs && seq <= lastSeq) {
		mu.Unlock()
        conn.Write([]byte("-ERR The ID specified in XADD is equal or smaller than the target stream top item\r\n"))
        continue
    }
}
	

		//else so it means it is existed and stream type so we will just append in the end of the list
		value.streamValue = append(value.streamValue, newEntry)
		db[streamKey] = value
		//here after appending the entry into to the stream i will just need to notify if there is any waiters in this stream key

		if len(streamWaiters[streamKey]) > 0 {
    result := StreamWaitResult{
        key:   streamKey,
        entry: newEntry,
    }
    ch := streamWaiters[streamKey][0]
    streamWaiters[streamKey] = streamWaiters[streamKey][1:]
    ch <- result
}
		mu.Unlock()

	}

	//we return back in the end the id of the newly added entry as a bulk string 
	conn.Write([]byte(fmt.Sprintf("$%d\r\n%s\r\n", len(entryId), entryId)))
} else if (command == "XRANGE"){

	//its main goal is to retrieve a range of entries from a stream so it takes start id and the end id
	//and the seq num is optional its okay if the user not pass it and we will put for its start =0 and for end its max 
    streamKey := splitted[4]
    startId := splitted[6]
    endId := splitted[8]


	//then preparing the start id and handle if the user not enter its seq number to put it as 0
	var startMs, startSeq int
    startParts := strings.Split(startId, "-")
    startMs, _ = strconv.Atoi(startParts[0])
    if len(startParts) == 2 {
        startSeq, _ = strconv.Atoi(startParts[1])
    } else {
        startSeq = 0
    }

	//if the start date sending - so we will have in the parts "" "" and the empty array converted to 0 which already handling the query with -



	//now preparing the end date and handle if the user not enter its seq number to put it very large max number
	var endMs, endSeq int
    endParts := strings.Split(endId, "-")
    endMs, _ = strconv.Atoi(endParts[0])
    if len(endParts) == 2 {
        endSeq, _ = strconv.Atoi(endParts[1])
    } else {
		//this check is also handled the stage of the query with using + 
        endSeq = 9999999999
    }


	//now we need to get the stream from the db to then starting querying in the range
	//now in this there is 2 approaches the first is to get snapshot of what already existed in the current stream ket from the entries and if there is any one add we will not print them
	//or just we will blocking anyone else to add new stream entries in this stream key until we get query 

	//WHICH ONE TO CHOOSE?
	//what already redis done is to get snapshot but why it takes this decision?



	//now we get copy(snapshot) of the current stream entries
	mu.Lock()
    value, exists := db[streamKey]
    mu.Unlock()

    if !exists || value.keyType != "stream" {
        conn.Write([]byte("*0\r\n"))
        continue
    }

	//now lets preparing the array of the stream entries that >=start id and <=end id
	var matchingEntries []StreamEntry
    for _, entry := range value.streamValue {
        // parse entry id
        entryParts := strings.Split(entry.ID, "-")
        entryMs, _ := strconv.Atoi(entryParts[0])
        entrySeq, _ := strconv.Atoi(entryParts[1])

        // check if entry is within range (inclusive)
        afterStart := entryMs > startMs || (entryMs == startMs && entrySeq >= startSeq)
        beforeEnd := entryMs < endMs || (entryMs == endMs && entrySeq <= endSeq)

        if afterStart && beforeEnd {
            matchingEntries = append(matchingEntries, entry)
        }
    }


	//now just the last step here is to just preparing the RESP array response and return it
	response := fmt.Sprintf("*%d\r\n", len(matchingEntries))
    for _, entry := range matchingEntries {
        // each entry is array of 2: [id, fields_array]
        response += "*2\r\n"
        // first element: entry id as bulk string
        response += fmt.Sprintf("$%d\r\n%s\r\n", len(entry.ID), entry.ID)
        // second element: fields array
        response += fmt.Sprintf("*%d\r\n", len(entry.Fields))
        for _, f := range entry.Fields {
            response += fmt.Sprintf("$%d\r\n%s\r\n", len(f), f)
        }
    }

    conn.Write([]byte(response))



} else if (command == "XREAD") {
    // Parse the command
    isBlocking := false
    blockMs := 0
    
    // Find BLOCK parameter
    for i, s := range splitted {
        if strings.ToUpper(s) == "BLOCK" {
            isBlocking = true
            if i+1 < len(splitted) {
                blockMs, _ = strconv.Atoi(splitted[i+1])
            }
            break
        }
    }
    
    // Find STREAMS keyword
    streamsIndex := -1
    for i := 0; i < len(splitted); i++ {
        if strings.ToUpper(splitted[i]) == "STREAMS" {
            streamsIndex = i
            break
        }
    }
    
    if streamsIndex == -1 {
        conn.Write([]byte("-ERR wrong number of arguments\r\n"))
        continue
    }
    
    total := len(splitted) - (streamsIndex + 1)
    numStreams := total / 2
    
    // Collect stream keys and their starting IDs
    streamKeys := make([]string, numStreams)
    startIds := make([]string, numStreams)
    
    for i := 0; i < numStreams; i++ {
        streamKeys[i] = splitted[streamsIndex+1+i]
        startIds[i] = splitted[streamsIndex+1+numStreams+i]
    }
    
    // Check for immediate data
    type StreamData struct {
        key     string
        entries []StreamEntry
    }
    
    var results []StreamData
    
    mu.Lock()
    for i := 0; i < numStreams; i++ {
        streamKey := streamKeys[i]
        startId := startIds[i]
        
        // Parse the start ID
        parts := strings.Split(startId, "-")
        startMs, _ := strconv.Atoi(parts[0])
        startSeq := 0
        if len(parts) == 2 {
            startSeq, _ = strconv.Atoi(parts[1])
        }
        
        value, exists := db[streamKey]
        if !exists || value.keyType != "stream" {
            continue
        }
        
        // Find entries greater than start ID
        var matching []StreamEntry
        for _, entry := range value.streamValue {
            entryParts := strings.Split(entry.ID, "-")
            entryMs, _ := strconv.Atoi(entryParts[0])
            entrySeq, _ := strconv.Atoi(entryParts[1])
            
            if entryMs > startMs || (entryMs == startMs && entrySeq > startSeq) {
                matching = append(matching, entry)
            }
        }
        
        if len(matching) > 0 {
            results = append(results, StreamData{
                key:     streamKey,
                entries: matching,
            })
        }
    }
    mu.Unlock()
    
    // If we have data, return it immediately
    if len(results) > 0 {
        // Build RESP response
        resp := fmt.Sprintf("*%d\r\n", len(results))
        for _, rd := range results {
            resp += "*2\r\n"
            resp += fmt.Sprintf("$%d\r\n%s\r\n", len(rd.key), rd.key)
            resp += fmt.Sprintf("*%d\r\n", len(rd.entries))
            for _, entry := range rd.entries {
                resp += "*2\r\n"
                resp += fmt.Sprintf("$%d\r\n%s\r\n", len(entry.ID), entry.ID)
                resp += fmt.Sprintf("*%d\r\n", len(entry.Fields))
                for _, field := range entry.Fields {
                    resp += fmt.Sprintf("$%d\r\n%s\r\n", len(field), field)
                }
            }
        }
        conn.Write([]byte(resp))
        continue
    }
    
    // If not blocking, return empty array
    if !isBlocking {
        conn.Write([]byte("*0\r\n"))
        continue
    }
    
    // BLOCKING MODE - Fix: Check again under mutex before blocking
    // There's a race condition where data might have been added between the check above and registering the waiter
    mu.Lock()
    shouldBlock := true
    for i := 0; i < numStreams && shouldBlock; i++ {
        streamKey := streamKeys[i]
        startId := startIds[i]
        
        parts := strings.Split(startId, "-")
        startMs, _ := strconv.Atoi(parts[0])
        startSeq := 0
        if len(parts) == 2 {
            startSeq, _ = strconv.Atoi(parts[1])
        }
        
        value, exists := db[streamKey]
        if exists && value.keyType == "stream" {
            for _, entry := range value.streamValue {
                entryParts := strings.Split(entry.ID, "-")
                entryMs, _ := strconv.Atoi(entryParts[0])
                entrySeq, _ := strconv.Atoi(entryParts[1])
                
                if entryMs > startMs || (entryMs == startMs && entrySeq > startSeq) {
                    // Found data! Don't block
                    results = append(results, StreamData{
                        key:     streamKey,
                        entries: []StreamEntry{entry},
                    })
                    shouldBlock = false
                    break
                }
            }
        }
    }
    
    if !shouldBlock {
        mu.Unlock()
        // Return the data we found
        resp := fmt.Sprintf("*%d\r\n", len(results))
        for _, rd := range results {
            resp += "*2\r\n"
            resp += fmt.Sprintf("$%d\r\n%s\r\n", len(rd.key), rd.key)
            resp += fmt.Sprintf("*%d\r\n", len(rd.entries))
            for _, entry := range rd.entries {
                resp += "*2\r\n"
                resp += fmt.Sprintf("$%d\r\n%s\r\n", len(entry.ID), entry.ID)
                resp += fmt.Sprintf("*%d\r\n", len(entry.Fields))
                for _, field := range entry.Fields {
                    resp += fmt.Sprintf("$%d\r\n%s\r\n", len(field), field)
                }
            }
        }
        conn.Write([]byte(resp))
        continue
    }
    
    // Now register the waiter
    ch := make(chan StreamWaitResult, 1)
    for i := 0; i < numStreams; i++ {
        streamKey := streamKeys[i]
        streamWaiters[streamKey] = append(streamWaiters[streamKey], ch)
    }
    mu.Unlock()
    
    // Wait for data or timeout
    if blockMs == 0 {
        // Block forever
        result := <-ch
        resp := "*1\r\n"
        resp += "*2\r\n"
        resp += fmt.Sprintf("$%d\r\n%s\r\n", len(result.key), result.key)
        resp += "*1\r\n"
        resp += "*2\r\n"
        resp += fmt.Sprintf("$%d\r\n%s\r\n", len(result.entry.ID), result.entry.ID)
        resp += fmt.Sprintf("*%d\r\n", len(result.entry.Fields))
        for _, field := range result.entry.Fields {
            resp += fmt.Sprintf("$%d\r\n%s\r\n", len(field), field)
        }
        conn.Write([]byte(resp))
    } else {
        // Block with timeout
        select {
        case result := <-ch:
            resp := "*1\r\n"
            resp += "*2\r\n"
            resp += fmt.Sprintf("$%d\r\n%s\r\n", len(result.key), result.key)
            resp += "*1\r\n"
            resp += "*2\r\n"
            resp += fmt.Sprintf("$%d\r\n%s\r\n", len(result.entry.ID), result.entry.ID)
            resp += fmt.Sprintf("*%d\r\n", len(result.entry.Fields))
            for _, field := range result.entry.Fields {
                resp += fmt.Sprintf("$%d\r\n%s\r\n", len(field), field)
            }
            conn.Write([]byte(resp))
        case <-time.After(time.Duration(blockMs) * time.Millisecond):
            // Timeout - remove waiter from all streams
            mu.Lock()
            for i := 0; i < numStreams; i++ {
                streamKey := streamKeys[i]
                chans := streamWaiters[streamKey]
                for j, c := range chans {
                    if c == ch {
                        streamWaiters[streamKey] = append(chans[:j], chans[j+1:]...)
                        break
                    }
                }
            }
            mu.Unlock()
            conn.Write([]byte("*-1\r\n"))
        }
    }
}


}//for loopa

}(conn)// go

}//for bigger for loop



}//for main method
