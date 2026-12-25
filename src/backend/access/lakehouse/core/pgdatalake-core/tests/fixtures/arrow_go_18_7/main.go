// Writes the two files beside this one with Arrow for Go 18.7.0, whose Bloom
// filters lack the values of dictionary arrays (apache/arrow-go#1164):
//
//	go mod init files && go get github.com/apache/arrow-go/v18@v18.7.0
//	go run . DIRECTORY
package main

import (
	"os"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
)

func check(err error) {
	if err != nil {
		panic(err)
	}
}

// Two groups of 1,000 rows. Each holds 0, 2, up to 198 in 10 rows, and its
// filter holds none of them. With `split`, the rows of a group come in two
// arrays of 100 and 900 rows with different dictionaries. The writer then
// leaves the dictionary, and the filter holds the values of the second array
// only: 98 is in the first alone.
func write(path string, split bool) {
	kind := &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int32, ValueType: arrow.PrimitiveTypes.Int64}
	schema := arrow.NewSchema([]arrow.Field{{Name: "n", Type: kind, Nullable: true}}, nil)
	file, err := os.Create(path)
	check(err)
	writer, err := pqarrow.NewFileWriter(schema, file, parquet.NewWriterProperties(
		parquet.WithBloomFilterEnabledFor("n", true), parquet.WithBloomFilterNDVFor("n", 100)),
		pqarrow.DefaultWriterProps())
	check(err)
	rows := func(from, to int, value func(int) int64) {
		builder := array.NewBuilder(memory.DefaultAllocator, kind).(*array.Int64DictionaryBuilder)
		for i := from; i < to; i++ {
			check(builder.Append(value(i)))
		}
		values := builder.NewArray()
		check(writer.WriteBuffered(array.NewRecord(schema, []arrow.Array{values}, int64(to-from))))
	}
	for group := 0; group < 2; group++ {
		if group > 0 {
			writer.NewBufferedRowGroup()
		}
		if split {
			rows(0, 100, func(i int) int64 { return int64(i) * 2 })
			rows(100, 1000, func(i int) int64 {
				if i%100 == 50 {
					return 0
				}
				return int64(99-i%100) * 2
			})
		} else {
			rows(0, 1000, func(i int) int64 { return int64(i%100) * 2 })
		}
	}
	check(writer.Close())
}

func main() {
	write(os.Args[1]+"/empty.parquet", false)
	write(os.Args[1]+"/half.parquet", true)
}
