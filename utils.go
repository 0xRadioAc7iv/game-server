package main

import (
	"fmt"
	"strconv"
)

func StringToUint64(msg string) (uint64, error) {
	connIdUint, err := strconv.ParseUint(msg, 10, 64)
	if err != nil {
		fmt.Println("Error parsing connection ID:", err)
		return 0, err
	}
	return connIdUint, nil
}
