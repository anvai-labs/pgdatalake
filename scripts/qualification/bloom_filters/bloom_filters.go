// Writes files of Arrow for Go with Bloom filters for bloom_filters.py.
// Run it from a copy in an empty directory, with the release to look at:
//
//	go mod init filters && go get github.com/apache/arrow-go/v18@v18.8.0
//	go mod tidy && go run bloom_filters.go DIR
package main

import (
	"fmt"
	"os"
	"strings"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
)

const group, groups = 12288, 2

func must(err error) {
	if err != nil {
		panic(err)
	}
}

func text(n int) string {
	ends := []string{"", "a", "\u00e9", "\u20ac", strings.Repeat("c", 12), strings.Repeat("e", 300)}
	if n == 0 {
		return ""
	}
	return fmt.Sprintf("%d%s", n, ends[(n+3000)/2%len(ends)])
}

func main() {
	n := 0
	for _, kind := range []arrow.DataType{arrow.PrimitiveTypes.Int32, arrow.PrimitiveTypes.Int64,
		arrow.BinaryTypes.String, arrow.BinaryTypes.LargeString} {
		for _, keyed := range []bool{false, true} {
			// No dictionary builder takes large strings.
			if keyed && kind.ID() == arrow.LARGE_STRING {
				continue
			}
			for _, distinct := range []int{50, 3000} {
				for _, dictionary := range []bool{false, true} {
					for _, limit := range []int64{256, 1 << 20} {
						n++
						write(fmt.Sprintf("%s/%d.parquet", os.Args[1], n), kind, keyed, distinct, dictionary, limit)
					}
				}
			}
		}
	}
}

func write(path string, kind arrow.DataType, keyed bool, distinct int, dictionary bool, limit int64) {
	column := kind
	if keyed {
		column = &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int32, ValueType: kind}
	}
	schema := arrow.NewSchema([]arrow.Field{{Name: "v", Type: column, Nullable: true}}, nil)
	file, err := os.Create(path)
	must(err)
	properties := parquet.NewWriterProperties(parquet.WithBloomFilterEnabledFor("v", true),
		parquet.WithBloomFilterNDVFor("v", int64(distinct)), parquet.WithDictionaryDefault(dictionary),
		parquet.WithDictionaryPageSizeLimit(limit))
	writer, err := pqarrow.NewFileWriter(schema, file, properties, pqarrow.DefaultWriterProps())
	must(err)
	for g := 0; g < groups; g++ {
		builder := array.NewBuilder(memory.DefaultAllocator, column)
		for i := 0; i < group; i++ {
			value := i*7919%distinct*2 - distinct + g
			if i%7 == 0 {
				builder.AppendNull()
				continue
			}
			switch b := builder.(type) {
			case *array.Int32Builder:
				b.Append(int32(value))
			case *array.Int64Builder:
				b.Append(int64(value))
			case *array.StringBuilder:
				b.Append(text(value))
			case *array.LargeStringBuilder:
				b.Append(text(value))
			case *array.Int32DictionaryBuilder:
				must(b.Append(int32(value)))
			case *array.Int64DictionaryBuilder:
				must(b.Append(int64(value)))
			case *array.BinaryDictionaryBuilder:
				must(b.AppendString(text(value)))
			default:
				panic(fmt.Sprintf("%T", b))
			}
		}
		values := builder.NewArray()
		must(writer.Write(array.NewRecord(schema, []arrow.Array{values}, int64(values.Len()))))
	}
	must(writer.Close())
}
