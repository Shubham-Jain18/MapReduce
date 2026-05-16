package main

import (
	"fmt"
	"mapreduce/mapReduce"
	"os"
	"path/filepath"
	"time"
)

func main() {
	if len(os.Args) < 2 {
        fmt.Println("Usage: go run main.go [input_files...]")
        os.Exit(1)
    }

    var targetFiles []string

    // Iterate through arguments and expand any wildcards manually
    for _, arg := range os.Args[1:] {
        matches, err := filepath.Glob(arg)
        if err != nil || len(matches) == 0 {
            // If it is not a wildcard or matches nothing, append the literal string
            targetFiles = append(targetFiles, arg)
        } else {
            // Append all matched filenames
            targetFiles = append(targetFiles, matches...)
        }
    }

    fmt.Printf("[Coordinator] Initializing with %d files\n", len(targetFiles))
    for _, f := range targetFiles {
        fmt.Printf("[Coordinator] Input split: %s\n", f)
    }

	c := mapReduce.MakeCoordinator(10, targetFiles)

	for !c.Done() {time.Sleep(time.Second)}

	time.Sleep(time.Second)
}