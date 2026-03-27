package main

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"log"
	"os"
	"strings"
	"sync"
	"time"
)

func processFile(ctx context.Context, filePath string) FileInfo {
	info := FileInfo{Path: filePath}

	select {
	case <-ctx.Done():
		info.Error = ctx.Err()
		return info
	default:
	}

	select {
	case <-time.After(100 * time.Millisecond):
	case <-ctx.Done():
		info.Error = ctx.Err()
		return info
	}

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
		if lineCount%10 == 0 {
			select {
			case <-ctx.Done():
				info.Error = ctx.Err()
				return info
			default:
			}
		}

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

func worker(ctx context.Context, workerID int, input <-chan string, output chan<- FileInfo, wg *sync.WaitGroup) {
	defer wg.Done()

	log.Printf("👷 Worker %d started", workerID)

	for {
		select {
		case filePath, ok := <-input:
			if !ok {
				log.Printf("👷 Worker %d finished (channel closed)", workerID)
				return
			}

			log.Printf("👷 Worker %d processing: %s", workerID, filePath)
			result := processFile(ctx, filePath)

			select {
			case output <- result:
				log.Printf("✅ Worker %d finished: %s", workerID, filePath)
			case <-ctx.Done():
				log.Printf("⚠️ Worker %d cancelled while sending result: %s", workerID, filePath)
				return
			}

		case <-ctx.Done():
			log.Printf("⚠️ Worker %d cancelled by context", workerID)
			return
		}
	}
}
