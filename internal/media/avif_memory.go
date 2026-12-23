package media

const (
	// decoderMemoryLimit is the most linear memory any decode may use.
	decoderMemoryLimit = 1 << 30
	// decoderMemoryBase covers the decoder itself, which holds a few
	// megabytes before it reads the file.
	decoderMemoryBase = 64 << 20
	// decoderMemoryPerPixel covers the frame planes, libavif's RGB copy and
	// the output buffer: at most 26 bytes per pixel, measured on a 10-bit
	// 4:4:4 image with alpha, or about 34 with film grain added.
	decoderMemoryPerPixel = 40
)

// decoderMemoryBudget returns how much linear memory decoding a file of
// fileBytes that declares declaredPixels may use.
func decoderMemoryBudget(fileBytes, declaredPixels int64) uint64 {
	return uint64(min(decoderMemoryLimit, decoderMemoryBase+2*fileBytes+decoderMemoryPerPixel*declaredPixels))
}

// decoderMemory is a WASM linear memory with a fixed budget. The budget is
// allocated once, so growing never copies and never leaves an old buffer
// behind. It implements wazero's experimental.LinearMemory.
type decoderMemory struct {
	buffer []byte
}

func newDecoderMemory(budget uint64) *decoderMemory {
	return &decoderMemory{buffer: make([]byte, budget)}
}

// Reallocate returns the first size bytes, or nil when size is over the
// budget, which the module sees as a failed memory.grow.
func (m *decoderMemory) Reallocate(size uint64) []byte {
	if size > uint64(len(m.buffer)) {
		return nil
	}
	return m.buffer[:size]
}

// Free drops the buffer.
func (m *decoderMemory) Free() {
	m.buffer = nil
}
