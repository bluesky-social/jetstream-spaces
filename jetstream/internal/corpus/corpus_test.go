// Package corpus tests the segment codec against retained production data.
// The committed golden bytes detect writer and reader changes that agree with
// each other but violate the existing on-disk format.
package corpus

import "flag"

var updateGolden = flag.Bool("update", false, "regenerate golden testdata")
