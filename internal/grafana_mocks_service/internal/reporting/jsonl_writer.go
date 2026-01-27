package reporting

import (
	"bufio"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sync"
)

// Вообщем пока под каждый test id свой файлик, мне показалось так удобнее по крайней мере пока, готов к критике почему это лучше хранить
// одним файлом. Я выбрал такой способ так как нам так приятнее, запустили тест 1 и у нас файлик только с ним.
type JSONLWriter struct {
	baseDir string
	mu      sync.Mutex
	files   map[string]*os.File
	writers map[string]*bufio.Writer
}

func NewJSONLWriter(baseDir string) *JSONLWriter {
	return &JSONLWriter{
		baseDir: baseDir,
		files:   make(map[string]*os.File),
		writers: make(map[string]*bufio.Writer),
	}
}

// Write - записываем результаты, если некуда писать, созаем куда
func (w *JSONLWriter) Write(testID string, v any) error {
	w.mu.Lock()
	defer w.mu.Unlock()

	bw, ok := w.writers[testID]
	if !ok {
		dir := filepath.Join(w.baseDir, testID)
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return fmt.Errorf("mkdir reports dir: %w", err)
		}

		fpath := filepath.Join(dir, "results.jsonl")
		f, err := os.OpenFile(fpath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
		if err != nil {
			return fmt.Errorf("open results file: %w", err)
		}

		w.files[testID] = f
		w.writers[testID] = bufio.NewWriterSize(f, 1<<20)
		bw = w.writers[testID]
	}

	b, err := json.Marshal(v)
	if err != nil {
		return fmt.Errorf("marshal json: %w", err)
	}

	if _, err := bw.Write(append(b, '\n')); err != nil {
		return fmt.Errorf("write jsonl: %w", err)
	}

	return bw.Flush()
}

func (w *JSONLWriter) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()

	var firstErr error
	for _, bw := range w.writers {
		_ = bw.Flush()
	}
	for _, f := range w.files {
		if err := f.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}
