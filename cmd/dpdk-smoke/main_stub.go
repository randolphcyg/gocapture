//go:build !linux || !dpdk

package main

import "fmt"

func main() {
	fmt.Println("dpdk-smoke requires Linux and a build with -tags dpdk")
}
