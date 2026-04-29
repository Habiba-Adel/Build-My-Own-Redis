package main

//by default the roel is master until we didnot get the replica option
var serverConfig = struct {
	role string
	masterReplID      string //like the movie number in series 
	masterReplOffset  int//like the exact time in specific file of them 
	replicaOf         string
}{
	role: "master",
	masterReplID: "8371b4fb1155b71f4a04d3e1bc3e18c4a990aeeb",
	masterReplOffset: 0,
}