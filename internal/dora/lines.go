package dora

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
)

// 記録は、1 行に 1 件の JSON(JSON Lines)としてファイルに追記し、起動のときに読み直す。
// ファイルに書くのは 1 つのプロセスだけとする(Pod は 1 台)。

// readLines は、ファイルのすべての記録を読む。path が空のときと、ファイルがまだ無いときは、0 件とする。
func readLines[T any](path string) ([]T, error) {
	if path == "" {
		return nil, nil
	}
	f, err := os.Open(path) //nolint:gosec // パスは、運用する人が環境変数で決めたもの(利用者の入力ではない)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("open records: %w", err)
	}
	defer func() { _ = f.Close() }()

	var records []T
	scanner := bufio.NewScanner(f)
	for line := 1; scanner.Scan(); line++ {
		var r T
		if err := json.Unmarshal(scanner.Bytes(), &r); err != nil {
			return nil, fmt.Errorf("read %s line %d: %w", path, line, err)
		}
		records = append(records, r)
	}
	if err := scanner.Err(); err != nil {
		return nil, fmt.Errorf("read %s: %w", path, err)
	}
	return records, nil
}

// appendLine は、1 件の記録をファイルの最後に足す。path が空のときは何もしない。
func appendLine(path string, record any) error {
	if path == "" {
		return nil
	}
	line, err := json.Marshal(record)
	if err != nil {
		return fmt.Errorf("encode record: %w", err)
	}
	f, err := os.OpenFile(path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o600) //nolint:gosec // readLines と同じ
	if err != nil {
		return fmt.Errorf("open records: %w", err)
	}
	if _, err := f.Write(append(line, '\n')); err != nil {
		_ = f.Close()
		return fmt.Errorf("write record: %w", err)
	}
	if err := f.Close(); err != nil {
		return fmt.Errorf("write record: %w", err)
	}
	return nil
}
