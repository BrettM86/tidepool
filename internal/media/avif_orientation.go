package media

import (
	"encoding/binary"
	"iter"
)

// Adapted from isobmff.go and orientation.go of github.com/gen2brain/avif
// v0.6.0 (MIT, see libavif/LICENSE.gen2brain-avif).

// avifOrientation returns the EXIF orientation, 1 to 8, equivalent to the
// rotation (irot) and mirroring (imir) of an AVIF's primary item. It returns
// 1 when there is none or the boxes that carry it cannot be read.
func avifOrientation(data []byte) int {
	meta := firstBox(data, "meta")
	if len(meta) < 4 {
		return 1
	}
	meta = meta[4:] // version and flags
	var propertyContainer, associations []byte
	for boxType, payload := range boxes(firstBox(meta, "iprp")) {
		switch boxType {
		case "ipco":
			propertyContainer = payload
		case "ipma":
			associations = payload
		}
	}

	type property struct {
		boxType string
		payload []byte
	}
	var properties []property
	for boxType, payload := range boxes(propertyContainer) {
		properties = append(properties, property{boxType, payload})
	}
	indices := propertyIndices(associations, firstBox(meta, "pitm"))
	if len(indices) == 0 {
		// No association for the primary item: every property applies.
		for index := range properties {
			indices = append(indices, index+1)
		}
	}

	rotation, mirroring := 0, 0
	for _, index := range indices {
		if index < 1 || index > len(properties) || len(properties[index-1].payload) == 0 {
			continue
		}
		value := int(properties[index-1].payload[0])
		switch properties[index-1].boxType {
		case "irot":
			rotation = value & 3
		case "imir":
			mirroring = 1 + value&1
		}
	}
	// Indexed by quarter turns anticlockwise, then by mirroring: none, top
	// with bottom (axis 0), left with right (axis 1).
	return [4][3]int{
		{1, 4, 2},
		{8, 5, 7},
		{3, 2, 4},
		{6, 7, 5},
	}[rotation][mirroring]
}

// boxes yields the type and payload of each ISOBMFF box laid end to end in
// data, stopping at the first whose size does not fit.
func boxes(data []byte) iter.Seq2[string, []byte] {
	return func(yield func(string, []byte) bool) {
		for len(data) >= 8 {
			size, headerLength := uint64(binary.BigEndian.Uint32(data)), uint64(8)
			switch size {
			case 0: // to the end of the data
				size = uint64(len(data))
			case 1: // a 64-bit size follows the type
				if len(data) < 16 {
					return
				}
				size, headerLength = binary.BigEndian.Uint64(data[8:]), 16
			}
			if size < headerLength || size > uint64(len(data)) {
				return
			}
			if !yield(string(data[4:8]), data[headerLength:size]) {
				return
			}
			data = data[size:]
		}
	}
}

// firstBox returns the payload of the first box of type want, or nil.
func firstBox(data []byte, want string) []byte {
	for boxType, payload := range boxes(data) {
		if boxType == want {
			return payload
		}
	}
	return nil
}

// propertyIndices returns the 1-based property indices that the ipma payload
// associations gives the item named by the pitm payload primaryItem, or nil
// when either cannot be read or the item is not listed.
func propertyIndices(associations, primaryItem []byte) []int {
	var wantItem uint32
	switch {
	case len(primaryItem) >= 6 && primaryItem[0] == 0:
		wantItem = uint32(binary.BigEndian.Uint16(primaryItem[4:]))
	case len(primaryItem) >= 8:
		wantItem = binary.BigEndian.Uint32(primaryItem[4:])
	default:
		return nil
	}
	if len(associations) < 8 {
		return nil
	}
	itemSize, indexSize := 2, 1
	if associations[0] >= 1 {
		itemSize = 4
	}
	if associations[3]&1 != 0 {
		indexSize = 2
	}
	entryCount := binary.BigEndian.Uint32(associations[4:])
	rest := associations[8:]
	for range entryCount {
		if len(rest) < itemSize+1 {
			return nil
		}
		item := uint32(binary.BigEndian.Uint16(rest))
		if itemSize == 4 {
			item = binary.BigEndian.Uint32(rest)
		}
		indicesLength := int(rest[itemSize]) * indexSize
		rest = rest[itemSize+1:]
		if len(rest) < indicesLength {
			return nil
		}
		if item != wantItem {
			rest = rest[indicesLength:]
			continue
		}
		// The top bit of each index marks the property essential.
		var indices []int
		for offset := 0; offset < indicesLength; offset += indexSize {
			index := int(rest[offset] & 0x7f)
			if indexSize == 2 {
				index = index<<8 | int(rest[offset+1])
			}
			indices = append(indices, index)
		}
		return indices
	}
	return nil
}
