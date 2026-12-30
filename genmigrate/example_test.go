package genmigrate_test

import (
	"fmt"

	"github.com/thesyncim/vibemem/genmigrate"
)

func ExampleNormalizeRetirements() {
	extents, err := genmigrate.NormalizeRetirements([]genmigrate.FreeExtent{
		{Offset: 8192, Length: 4096},
		{Offset: 4096, Length: 4096},
		{Offset: 24576, Length: 4096},
	}, genmigrate.DefaultPhysicalPageQuantum)
	if err != nil {
		panic(err)
	}
	fmt.Println(len(extents), extents[0].Offset, extents[0].Length, extents[1].Offset)
	// Output:
	// 2 4096 8192 24576
}
