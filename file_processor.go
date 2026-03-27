package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"sort"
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

func (p *FileProcessor) ProcessDirectory(ctx context.Context, dirPath string, maxWorkers int) error {
	files, err := getFilesList(dirPath)
	if err != nil {
		return err
	}

	totalFiles := len(files)
	log.Printf("📁 Found %d files to process", totalFiles)
	log.Printf("🚀 Starting parallel processing with %d workers using context...", maxWorkers)

	input := make(chan string, totalFiles)
	output := make(chan FileInfo, totalFiles)
	done := make(chan bool, 1)

	for i := 0; i < maxWorkers; i++ {
		p.wg.Add(1)
		go worker(ctx, i+1, input, output, &p.wg)
	}

	go p.resultCollector(ctx, output, done, totalFiles)

	go func() {
		defer close(input)
		for i, file := range files {
			select {
			case input <- file:
				log.Printf("📨 Sent task %d/%d: %s", i+1, totalFiles, file)
			case <-ctx.Done():
				log.Printf("⚠️ Task distribution cancelled")
				return
			}
		}

		log.Printf("📨 All tasks distributed")
	}()

	go func() {
		p.wg.Wait()
		close(output)
		log.Printf("👷 All workers finished")
	}()

	select {
	case <-done:
		log.Printf("🎉 Processing completed successfully!")
		return nil
	case <-ctx.Done():
		log.Printf("⚠️ Processing cancelled: %v", ctx.Err())

		waitCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()

		waitDone := make(chan struct{})
		go func() {
			p.wg.Wait()
			close(waitDone)
		}()

		select {
		case <-waitDone:
			log.Printf("✅ All workers finished gracefully after cancellation")
		case <-waitCtx.Done():
			log.Printf("⏰ Some workers didn't finish in time after cancellation")
		}

		return ctx.Err()
	}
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
	cancelledCount := 0
	totalSize := int64(0)
	totalLines := 0
	totalWords := 0

	for _, stat := range stats {
		if stat.Error != nil {
			errorCount++
			if stat.Error == context.Canceled || stat.Error == context.DeadlineExceeded {
				cancelledCount++
			}
		} else {
			totalSize += stat.Size
			totalLines += stat.Lines
			totalWords += stat.Words
		}
	}

	fmt.Printf("\n📊 Итоги обработки (с context):\n")
	fmt.Printf("========================================\n")
	fmt.Printf("Всего файлов обработано: %d\n", totalFiles)
	fmt.Printf("Успешно: %d\n", totalFiles-errorCount)
	fmt.Printf("Ошибок: %d\n", errorCount)
	fmt.Printf("Отменено: %d\n", cancelledCount)
	fmt.Printf("Суммарный размер: %d байт\n", totalSize)
	fmt.Printf("Всего строк: %d\n", totalLines)
	fmt.Printf("Всего слов: %d\n", totalWords)

	if len(stats) > 0 {
		fmt.Printf("\n📁 Топ-5 самых крупных файлов:\n")
		largest := p.FindLargestFiles(5)
		for i, file := range largest {
			status := "✅"
			if file.Error != nil {
				if file.Error == context.Canceled || file.Error == context.DeadlineExceeded {
					status = "⏹️"
				} else {
					status = "❌"
				}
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

func (p *FileProcessor) resultCollector(ctx context.Context, output <-chan FileInfo, done chan<- bool, totalFiles int) {
	processedCount := 0

	defer func() {
		done <- true
	}()

	for {
		select {
		case result, ok := <-output:
			if !ok {
				log.Printf("📊 Result collector finished (channel closed)")
				return
			}

			p.mu.Lock()
			p.stats[result.Path] = result

			if result.Processed {
				p.duplicates[result.Hash] = append(p.duplicates[result.Hash], result.Path)
			}
			p.mu.Unlock()

			if result.Error != nil {
				if result.Error == context.Canceled || result.Error == context.DeadlineExceeded {
					log.Printf("⏹️ %s: CANCELLED - %v", result.Path, result.Error)
				} else {
					log.Printf("❌ %s: ERROR - %v", result.Path, result.Error)
				}
			} else {
				log.Printf("📊 %s: %d bytes, %d lines, %d words",
					result.Path, result.Size, result.Lines, result.Words)
			}

			processedCount++
			log.Printf("📈 Progress: %d/%d files processed", processedCount, totalFiles)

			if processedCount >= totalFiles {
				log.Printf("📊 Result collector finished (all files processed)")
				return
			}

		case <-ctx.Done():
			log.Printf("⚠️ Result collector cancelled by context")
			return
		}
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
