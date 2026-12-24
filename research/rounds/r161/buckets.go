package main

import (
	"github.com/spaolacci/murmur3"
	"os"
)

func main() {
	h := murmur3.New64()
	h.Write([]byte(os.Args[1]))
	os.Stdout.Write(h.Sum(nil))
}
