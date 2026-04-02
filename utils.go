package main

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"
	"strings"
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

func processFileWithError(ctx context.Context, filePath string) (FileInfo, error) {
	info := processFile(ctx, filePath)

	// Демонстрация: возвращаем ошибку для пустых файлов
	if info.Processed && info.Size == 0 {
		return info, fmt.Errorf("file is empty: %s", filePath)
	}

	return info, info.Error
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
