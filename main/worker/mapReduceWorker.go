package main

import (
	"mapreduce/mapReduce"
	"strconv"
	"strings"
	"unicode"
)
func Map(filename string, contents string) []mapReduce.KeyValue {
	words := strings.FieldsFunc(contents,splitter)
	var kva []mapReduce.KeyValue 
	for _,w:=range words {
		kva =append(kva,mapReduce.KeyValue{Key:w,Value:"1"})
	}
	return kva

}

func Reduce(key string, values []string) string {
	return strconv.Itoa(len(values))
}

func splitter(ch rune) bool {
	return !unicode.IsLetter(ch)
}

func main() {
	
	mapReduce.Worker(Map, Reduce)
}