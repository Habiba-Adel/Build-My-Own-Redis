package main

//by default the roel is master until we didnot get the replica option
var serverConfig = struct {
	role string
}{
	role: "master",
}