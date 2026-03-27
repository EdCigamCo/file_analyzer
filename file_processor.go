package main

import (
	"fmt"
	"log"
	"os"
	"path/filepath"
	"sort"
	"sync"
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

func (p *FileProcessor) ProcessDirectory(dirPath string, maxWorkers int) error {
	files, err := getFilesList(dirPath)
	if err != nil {
		return err
	}

	totalFiles := len(files)
	log.Printf("📁 Found %d files to process", totalFiles)
	log.Printf("🚀 Starting parallel processing with %d workers using channels...", maxWorkers)

	input := make(chan string, totalFiles)
	output := make(chan FileInfo, totalFiles)
	done := make(chan bool)

	for i := 0; i < maxWorkers; i++ {
		p.wg.Add(1)
		go worker(i+1, input, output, &p.wg)
	}

	go p.resultCollector(output, done, totalFiles)

	go func() {
		for _, file := range files {
			input <- file
		}
		close(input)
	}()

	p.wg.Wait()
	close(output)

	<-done
	log.Printf("🎉 All workers completed and results collected!")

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

	fmt.Printf("\n📊 Итоги обработки (с каналами):\n")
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

func (p *FileProcessor) resultCollector(output <-chan FileInfo, done chan<- bool, totalFiles int) {
	processedCount := 0

	for result := range output {
		p.mu.Lock()
		p.stats[result.Path] = result

		if result.Processed {
			p.duplicates[result.Hash] = append(p.duplicates[result.Hash], result.Path)
		}
		p.mu.Unlock()

		if result.Error != nil {
			log.Printf("❌ %s: ERROR - %v", result.Path, result.Error)
		} else {
			log.Printf("📊 %s: %d bytes, %d lines, %d words",
				result.Path, result.Size, result.Lines, result.Words)
		}

		processedCount++
		log.Printf("📈 Progress: %d/%d files processed", processedCount, totalFiles)
	}

	done <- true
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
