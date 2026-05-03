package main

import "flag"

func parseFlags() (id int32, port int) {
	idFlag := flag.Int("id", 1, "node id (1, 2 or 3)")
	portFlag := flag.Int("port", 50051, "gRPC listen port")
	flag.Parse()
	return int32(*idFlag), *portFlag
}