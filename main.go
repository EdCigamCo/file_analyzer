package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"time"
)

func main() {
	if len(os.Args) < 2 {
		fmt.Println("Использование: file_analyzer.exe <директория> [количество_воркеров] [таймаут]  (Windows)")
		fmt.Println("              ./file_analyzer <директория> [количество_воркеров] [таймаут]     (Linux/macOS)")
		fmt.Println("Пример: file_analyzer.exe ./test_files 3 5  (Windows)")
		fmt.Println("       ./file_analyzer ./test_files 3 5     (Linux/macOS)")
		return
	}
	dirPath := os.Args[1]

	var maxWorkers int
	if len(os.Args) >= 3 {
		_, err := fmt.Sscanf(os.Args[2], "%d", &maxWorkers)
		if err != nil {
			log.Printf("Invalid maxWorkers value, using default: 3")
			maxWorkers = 3
		}
	}

	var timeoutSeconds int
	if len(os.Args) >= 4 {
		_, err := fmt.Sscanf(os.Args[3], "%d", &timeoutSeconds)
		if err != nil {
			log.Printf("Invalid timeout value, using no timeout")
			timeoutSeconds = 0
		}
	}

	if _, err := os.Stat(dirPath); os.IsNotExist(err) {
		log.Fatalf("❌ Directory %s does not exist", dirPath)
	}

	processor := NewFileProcessor()

	var ctx context.Context
	var cancel context.CancelFunc

	if timeoutSeconds > 0 {
		ctx, cancel = context.WithTimeout(context.Background(), time.Duration(timeoutSeconds)*time.Second)
		log.Printf("⏰ Processing will timeout after %d seconds", timeoutSeconds)
	} else {
		ctx, cancel = context.WithCancel(context.Background())
	}

	defer cancel()

	go func() {
		sigChan := make(chan os.Signal, 1)
		// signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)

		select {
		case <-sigChan:
			log.Printf("⚠️ Received shutdown signal, cancelling processing...")
			cancel()
		case <-ctx.Done():
		}
	}()

	log.Printf("🚀 Starting to process directory: %s with %d workers", dirPath, maxWorkers)
	start := time.Now()

	err := processor.ProcessDirectory(ctx, dirPath, maxWorkers)

	duration := time.Since(start)

	if err != nil {
		if err == context.DeadlineExceeded {
			log.Printf("⏰ Processing cancelled due to timeout after %v", duration)
		} else if err == context.Canceled {
			log.Printf("⏹️ Processing cancelled by context after %v", duration)
		} else {
			log.Printf("❌ Error processing directory: %v", err)
		}
	} else {
		log.Printf("🎉 Context-aware processing completed in %v", duration)
	}

	processor.PrintSummary()
}
