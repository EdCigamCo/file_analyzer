package main

import (
	"context"
	"fmt"
	"golang.org/x/sync/errgroup"
	"log"
	"sort"
	"strings"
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
}

func NewFileProcessor() *FileProcessor {
	return &FileProcessor{
		stats:      make(map[string]FileInfo),
		duplicates: make(map[string][]string),
	}
}

func (p *FileProcessor) ProcessDirectoryWithErrgroup(ctx context.Context, dirPath string, maxWorkers int) error {
	// Получаем список файлов
	files, err := getFilesList(dirPath)
	if err != nil {
		return err
	}

	totalFiles := len(files)
	log.Printf("📁 Found %d files to process", totalFiles)
	log.Printf("🚀 Starting processing with errgroup (%d workers)...", maxWorkers)

	g, ctx := errgroup.WithContext(ctx)

	g.SetLimit(maxWorkers)

	// Канал для результатов (буферизованный для производительности)
	results := make(chan FileInfo, totalFiles)

	collectorDone := make(chan error, 1)
	go func() {
		collectorDone <- p.resultCollector(ctx, results, totalFiles)
	}()

	for _, file := range files {
		file := file // capture range variable

		g.Go(func() error {
			// Обрабатываем файл и возвращаем ошибку (если есть)
			result, err := processFileWithError(ctx, file)

			// Отправляем результат в канал, если контекст не отменен
			select {
			case results <- result:
				return err
			case <-ctx.Done():
				return ctx.Err()
			}
		})
	}

	log.Printf("⏳ Waiting for all file processing goroutines to complete...")
	processingErr := g.Wait()

	// Закрываем канал результатов после завершения всех обработчиков
	close(results)
	log.Printf("✅ All file processors completed, waiting for result collector...")

	// Ждем завершения сборщика результатов
	collectorErr := <-collectorDone

	if processingErr != nil {
		return fmt.Errorf("processing failed: %w", processingErr)
	}
	if collectorErr != nil && collectorErr != context.Canceled && collectorErr != context.DeadlineExceeded {
		return fmt.Errorf("result collection failed: %w", collectorErr)
	}

	log.Printf("🎉 Processing completed successfully!")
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

	fmt.Printf("\n📊 Итоги обработки (с errgroup):\n")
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
				} else if strings.Contains(file.Error.Error(), "file is empty") {
					status = "📭"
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

func (p *FileProcessor) resultCollector(ctx context.Context, output <-chan FileInfo, totalFiles int) error {
	processedCount := 0

	for {
		select {
		case result, ok := <-output:
			if !ok {
				log.Printf("📊 Result collector finished: processed %d/%d files",
					processedCount, totalFiles)
				return nil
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
				return nil
			}

		case <-ctx.Done():
			log.Printf("⚠️ Result collector cancelled: %v", ctx.Err())
			return ctx.Err()
		}
	}
}
