// Writes the file beside this one with github.com/parquet-go/parquet-go 0.32.1.
// When a column outgrows its dictionary, the Bloom filter holds the values of
// the dictionary only (parquet-go/parquet-go#707, fixed in 0.33.0):
//
//	go mod init files && go get github.com/parquet-go/parquet-go@v0.32.1
//	go run . half.parquet
package main

import (
	"os"

	"github.com/parquet-go/parquet-go"
)

type row struct {
	N int64 `parquet:"n,dict"`
}

func check(err error) {
	if err != nil {
		panic(err)
	}
}

// Two groups of 1,000 rows. Each holds 0, 2, up to 1,998 once, and both
// bounds come first.
func main() {
	file, err := os.Create(os.Args[1])
	check(err)
	writer := parquet.NewGenericWriter[row](file, parquet.DictionaryMaxBytes(256), parquet.PageBufferSize(256),
		parquet.BloomFilters(parquet.SplitBlockFilter(10, "n")), parquet.DeferBloomFiltersWithBuffers(parquet.NewBufferPool()))
	for group := 0; group < 2; group++ {
		rows := []row{{0}, {1998}}
		for n := int64(1); n < 999; n++ {
			rows = append(rows, row{n * 2})
		}
		for len(rows) > 0 {
			n := min(20, len(rows))
			_, err := writer.Write(rows[:n])
			check(err)
			rows = rows[n:]
		}
		check(writer.Flush())
	}
	check(writer.Close())
}
