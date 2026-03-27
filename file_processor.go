package main

import (
	"bufio"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"
)

type FileInfo struct {
	Path      string
	Size      int64
	Lines     int
	Words     int
	Hash      string
	Error     error
	Processed bool
}

type FileProcessor struct {
	stats      map[string]FileInfo
	duplicates map[string][]string
	mu         sync.RWMutex
	wg         sync.WaitGroup
}

func NewFileProcessor() *FileProcessor {
	return &FileProcessor{
		stats:      make(map[string]FileInfo),
		duplicates: make(map[string][]string),
	}
}

func (p *FileProcessor) processFile(filePath string) FileInfo {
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

func (p *FileProcessor) ProcessDirectory(dirPath string) error {
	files, err := getFilesList(dirPath)
	if err != nil {
		return err
	}
	log.Printf("📁 Found %d files to process", len(files))
	log.Printf("🚀 Starting parallel processing with goroutines...")

	for i, file := range files {
		p.wg.Add(1)

		go func() {
			defer p.wg.Done()
			log.Printf("🔄 Goroutine started for %d/%d: %s", i+1, len(files), file)
			result := p.processFile(file)
			p.saveResult(result)

			log.Printf("🏁 Goroutine finished for: %s", file)
		}()
	}

	log.Printf("⏳ Waiting for all goroutines to finish...")
	p.wg.Wait()
	log.Printf("🎉 All goroutines completed!")

	return nil
}

func (p *FileProcessor) GetStats() ([]FileInfo, map[string][]string) {
	p.mu.RLock()
	defer p.mu.RUnlock()

	stats := make([]FileInfo, 0, len(p.stats))
	for _, info := range p.stats {
		stats = append(stats, info)
	}
	sort.Slice(stats, func(i, j int) bool {
		return stats[i].Size > stats[j].Size
	})
	realDuplicates := make(map[string][]string)
	for hash, paths := range p.duplicates {
		if len(paths) > 1 {
			realDuplicates[hash] = paths
		}
	}
	return stats, realDuplicates
}

func (p *FileProcessor) FindLargestFiles(n int) []FileInfo {
	stats, _ := p.GetStats()
	if n > len(stats) {
		n = len(stats)
	}
	return stats[:n]
}

func (p *FileProcessor) PrintSummary() {
	stats, duplicates := p.GetStats()

	totalFiles := len(stats)
	errorCount := 0
	totalSize := int64(0)
	totalLines := 0
	totalWords := 0

	for _, stat := range stats {
		if stat.Error != nil {
			errorCount++
		} else {
			totalSize += stat.Size
			totalLines += stat.Lines
			totalWords += stat.Words
		}
	}

	fmt.Printf("\n📊 Итоги обработки:\n")
	fmt.Printf("========================================\n")
	fmt.Printf("Всего файлов обработано: %d\n", totalFiles)
	fmt.Printf("Успешно: %d\n", totalFiles-errorCount)
	fmt.Printf("Ошибок: %d\n", errorCount)
	fmt.Printf("Суммарный размер: %d байт\n", totalSize)
	fmt.Printf("Всего строк: %d\n", totalLines)
	fmt.Printf("Всего слов: %d\n", totalWords)

	if len(stats) > 0 {
		fmt.Printf("\n📁 Топ-5 самых крупных файлов:\n")
		largest := p.FindLargestFiles(5)
		for i, file := range largest {
			status := "✅"
			if file.Error != nil {
				status = "❌"
			}
			fmt.Printf("%d. %s %s (%d байт, %d строк)\n",
				i+1, status, file.Path, file.Size, file.Lines)
		}
	}

	if len(duplicates) > 0 {
		fmt.Printf("\n🔄 Найдено %d групп дублей:\n", len(duplicates))
		duplicateCount := 0
		for hash, paths := range duplicates {
			fmt.Printf("Хеш %s... (файлов: %d):\n", hash[:16], len(paths))
			for _, path := range paths {
				fmt.Printf("  - %s\n", path)
				duplicateCount++
			}
		}
		fmt.Printf("Всего файлов-дублей: %d\n", duplicateCount)
	} else {
		fmt.Printf("\n✅ Дубликаты не обнаружены\n")
	}
}

func (p *FileProcessor) saveResult(result FileInfo) {
	p.mu.Lock()
	defer p.mu.Unlock()

	p.stats[result.Path] = result

	if result.Processed {
		p.duplicates[result.Hash] = append(p.duplicates[result.Hash], result.Path)
	}

	if result.Error != nil {
		log.Printf("❌ %s: ERROR - %v", result.Path, result.Error)
	} else {
		log.Printf("✅ %s: %d bytes, %d lines, %d words",
			result.Path, result.Size, result.Lines, result.Words)
	}
}

func getFilesList(dirPath string) ([]string, error) {
	var files []string

	entries, err := os.ReadDir(dirPath)
	if err != nil {
		return nil, err
	}
	for _, entry := range entries {
		if !entry.IsDir() {
			files = append(files, filepath.Join(dirPath, entry.Name()))
		}
	}
	return files, nil
}
