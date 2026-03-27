package main

import (
	"fmt"
	"log"
	"os"
	"time"
)

func main() {
	if len(os.Args) < 2 {
		fmt.Println("Использование: file_analyzer.exe <путь_к_директории>  (Windows)")
		fmt.Println("              ./file_analyzer <путь_к_директории>     (Linux/macOS)")
		fmt.Println("Пример: file_analyzer.exe ./test_files  (Windows)")
		fmt.Println("       ./file_analyzer ./test_files     (Linux/macOS)")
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

	if _, err := os.Stat(dirPath); os.IsNotExist(err) {
		log.Fatalf("❌ Directory %s does not exist", dirPath)
	}

	processor := NewFileProcessor()

	log.Printf("🚀 Starting to process directory: %s with %d workers", dirPath, maxWorkers)
	start := time.Now()

	if err := processor.ProcessDirectory(dirPath, maxWorkers); err != nil {
		log.Fatalf("❌ Error processing directory: %v", err)
	}

	duration := time.Since(start)
	log.Printf("🎉 Channel-based processing completed in %v", duration)

	processor.PrintSummary()
}
