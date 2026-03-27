package main

import (
	"bufio"
	"crypto/sha256"
	"encoding/hex"
	"log"
	"os"
	"strings"
	"sync"
	"time"
)

func processFile(filePath string) FileInfo {
	time.Sleep(100 * time.Millisecond)

	info := FileInfo{Path: filePath}

	fileInfo, err := os.Stat(filePath)
	if err != nil {
		info.Error = err
		return info
	}

	info.Size = fileInfo.Size()

	file, err := os.Open(filePath)
	if err != nil {
		info.Error = err
		return info
	}

	defer file.Close()

	scanner := bufio.NewScanner(file)
	lineCount := 0
	wordCount := 0
	content := ""

	for scanner.Scan() {
		line := scanner.Text()
		lineCount++
		words := strings.Fields(line)
		wordCount += len(words)
		content += line + "\n"
	}

	if err := scanner.Err(); err != nil {
		info.Error = err
		return info
	}

	info.Lines = lineCount
	info.Words = wordCount

	hash := sha256.Sum256([]byte(content))
	info.Hash = hex.EncodeToString(hash[:])
	info.Processed = true

	return info
}

func worker(workerID int, input <-chan string, output chan<- FileInfo, wg *sync.WaitGroup) {
	defer wg.Done()

	for filePath := range input {
		log.Printf("👷 Worker %d processing: %s", workerID, filePath)

		result := processFile(filePath)
		output <- result

		log.Printf("✅ Worker %d finished: %s", workerID, filePath)
	}
}
