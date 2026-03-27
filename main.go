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

	if _, err := os.Stat(dirPath); os.IsNotExist(err) {
		log.Fatalf("❌ Directory %s does not exist", dirPath)
	}

	processor := NewFileProcessor()

	log.Printf("🚀 Starting to process directory: %s", dirPath)
	start := time.Now()

	if err := processor.ProcessDirectory(dirPath); err != nil {
		log.Fatalf("❌ Error processing directory: %v", err)
	}

	duration := time.Since(start)
	log.Printf("🎉 Parallel processing completed in %v", duration)

	processor.PrintSummary()
}
