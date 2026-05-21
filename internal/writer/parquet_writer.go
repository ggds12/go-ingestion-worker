package writer

import (
	"context"
	"fmt"
	"os"
	"path/filepath"

	"github.com/apache/arrow/go/v14/arrow"
	"github.com/apache/arrow/go/v14/arrow/array"
	"github.com/apache/arrow/go/v14/arrow/memory"
	"github.com/apache/arrow/go/v14/parquet"
	"github.com/apache/arrow/go/v14/parquet/pqarrow"
)

type ParquetWriter struct {
	outputDir string
}

func New(outputDir string) *ParquetWriter {
	return &ParquetWriter{outputDir: outputDir}
}

func (w *ParquetWriter) Write(_ context.Context, records []map[string]any, source, date string, part int) (string, error) {
	if len(records) == 0 {
		return "", fmt.Errorf("no records to write")
	}

	keys := collectKeys(records[0])
	fields := make([]arrow.Field, len(keys))
	for i, k := range keys {
		fields[i] = arrow.Field{Name: k, Type: arrow.BinaryTypes.String, Nullable: true}
	}
	schema := arrow.NewSchema(fields, nil)

	mem := memory.NewGoAllocator()
	builders := make([]*array.StringBuilder, len(keys))
	for i := range builders {
		builders[i] = array.NewStringBuilder(mem)
		defer builders[i].Release()
	}

	for _, rec := range records {
		for i, k := range keys {
			if v, ok := rec[k]; ok && v != nil {
				builders[i].Append(fmt.Sprintf("%v", v))
			} else {
				builders[i].AppendNull()
			}
		}
	}

	cols := make([]arrow.Array, len(keys))
	for i, b := range builders {
		cols[i] = b.NewArray()
		defer cols[i].Release()
	}

	arrowRec := array.NewRecord(schema, cols, int64(len(records)))
	defer arrowRec.Release()

	if err := os.MkdirAll(w.outputDir, 0o755); err != nil {
		return "", fmt.Errorf("create output dir: %w", err)
	}

	filename := fmt.Sprintf("%s_%s_part%04d.parquet", source, date, part)
	path := filepath.Join(w.outputDir, filename)

	f, err := os.Create(path)
	if err != nil {
		return "", fmt.Errorf("create file %q: %w", path, err)
	}
	defer f.Close()

	pw, err := pqarrow.NewFileWriter(schema, f, parquet.NewWriterProperties(), pqarrow.DefaultWriterProps())
	if err != nil {
		return "", fmt.Errorf("create parquet writer: %w", err)
	}
	if err := pw.Write(arrowRec); err != nil {
		return "", fmt.Errorf("write record: %w", err)
	}
	if err := pw.Close(); err != nil {
		return "", fmt.Errorf("close parquet writer: %w", err)
	}

	return path, nil
}

func collectKeys(m map[string]any) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	return keys
}
