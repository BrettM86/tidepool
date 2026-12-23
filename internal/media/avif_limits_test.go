package media

import (
	"errors"
	"image/color"
	"runtime"
	"testing"
)

var limitsGrey = color.NRGBA{R: 70, G: 70, B: 70, A: 255}

func TestTranscodeAVIFFrameLargerThanDeclaredIsUndecodable(t *testing.T) {
	largeFrame := readTestdata(t, "frame-8192x8192-10bit-444.avif")

	tests := []struct {
		name          string
		width, height uint32
	}{
		{name: "declared 1x1", width: 1, height: 1},
		{name: "declared 100x100", width: 100, height: 100},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			source := withDeclaredDimensions(t, largeFrame, test.width, test.height)

			_, _, err := TranscodeAVIF(boundedContext(t), source, generousMaxBytes)
			if !errors.Is(err, ErrUndecodable) {
				t.Fatalf("err = %v, want ErrUndecodable", err)
			}
		})
	}

	t.Run("ordinary image afterwards still transcodes", func(t *testing.T) {
		source := encodeAVIF(t, uniformImage(16, 16, color.NRGBA{R: 200, G: 100, B: 50, A: 255}), losslessOptions)

		out, mimeType, err := TranscodeAVIF(boundedContext(t), source, generousMaxBytes)
		if err != nil {
			t.Fatalf("TranscodeAVIF: %v", err)
		}
		if mimeType != "image/jpeg" {
			t.Fatalf("mimeType = %q, want image/jpeg", mimeType)
		}
		img := decodeJPEGOutput(t, out)
		assertDimensions(t, img, 16, 16)
		assertColourNear(t, "centre pixel", nrgbaAt(img, 8, 8), color.NRGBA{R: 200, G: 100, B: 50, A: 255}, 6)
	})
}

func TestTranscodeAVIFZeroedPayloadIsUndecodable(t *testing.T) {
	source := withZeroedPayload(t, encodeAVIF(t, uniformImage(16, 16, limitsGrey), losslessOptions))

	_, _, err := TranscodeAVIF(boundedContext(t), source, generousMaxBytes)
	if !errors.Is(err, ErrUndecodable) {
		t.Fatalf("err = %v, want ErrUndecodable", err)
	}
}

// Each transcode reserves at least 128 MiB of decoder memory, which stays
// reachable from the shared runtime until its module instances are closed.
func TestTranscodeAVIFReleasesDecoderMemory(t *testing.T) {
	valid := encodeAVIF(t, uniformImage(16, 16, limitsGrey), losslessOptions)
	zeroed := withZeroedPayload(t, valid)
	transcodeBoth := func() {
		if _, _, err := TranscodeAVIF(boundedContext(t), valid, generousMaxBytes); err != nil {
			t.Fatalf("TranscodeAVIF(valid): %v", err)
		}
		if _, _, err := TranscodeAVIF(boundedContext(t), zeroed, generousMaxBytes); !errors.Is(err, ErrUndecodable) {
			t.Fatalf("TranscodeAVIF(zeroed): err = %v, want ErrUndecodable", err)
		}
	}
	liveHeap := func() int64 {
		runtime.GC()
		runtime.GC()
		var stats runtime.MemStats
		runtime.ReadMemStats(&stats)
		return int64(stats.HeapAlloc)
	}

	transcodeBoth() // Compiles the module, which stays loaded.
	before := liveHeap()
	for range 3 {
		transcodeBoth()
	}
	if growth := liveHeap() - before; growth > 64<<20 {
		t.Fatalf("live heap grew by %d MiB over 6 transcodes, want at most 64", growth>>20)
	}
}

// libavif decodes an 'avis' file from its track, not from its primary item.
func TestTranscodeAVIFSequenceTrackIsBounded(t *testing.T) {
	itemOBUs, itemCodecConfig := stillItemData(t, encodeAVIF(t, uniformImage(8, 8, limitsGrey), fastOptions))
	wideOBUs, wideCodecConfig := stillItemData(t, encodeAVIF(t, uniformImage(8200, 8, limitsGrey), fastOptions))
	largeOBUs, largeCodecConfig := stillItemData(t, readTestdata(t, "frame-8192x8192-10bit-444.avif"))

	tests := []struct {
		name                    string
		trackOBUs               []byte
		trackCodecConfig        []byte
		trackWidth, trackHeight uint32
		want                    error
	}{
		{name: "track declared 8200x8", trackOBUs: wideOBUs, trackCodecConfig: wideCodecConfig, trackWidth: 8200, trackHeight: 8, want: ErrImageTooLarge},
		{name: "8192x8192 frame in a track declared 8x8", trackOBUs: largeOBUs, trackCodecConfig: largeCodecConfig, trackWidth: 8, trackHeight: 8, want: ErrUndecodable},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			source := avifSequence{
				itemOBUs: itemOBUs, itemCodecConfig: itemCodecConfig, itemWidth: 8, itemHeight: 8,
				trackOBUs: test.trackOBUs, trackCodecConfig: test.trackCodecConfig, trackWidth: test.trackWidth, trackHeight: test.trackHeight,
			}.build()

			_, _, err := TranscodeAVIF(boundedContext(t), source, generousMaxBytes)
			if !errors.Is(err, test.want) {
				t.Fatalf("err = %v, want %v", err, test.want)
			}
		})
	}
}

// Every alpha sample is 1022 of 1023, which rounds to 255 at 8 bits.
func TestTranscodeAVIFNearOpaqueTenBitBecomesPNG(t *testing.T) {
	out, mimeType, err := TranscodeAVIF(boundedContext(t), readTestdata(t, "alpha-1022-of-1023-10bit.avif"), generousMaxBytes)
	if err != nil {
		t.Fatalf("TranscodeAVIF: %v", err)
	}
	if mimeType != "image/png" {
		t.Fatalf("mimeType = %q, want image/png", mimeType)
	}
	img := decodePNGOutput(t, out)
	assertDimensions(t, img, 64, 48)
	assertColourNear(t, "centre pixel", nrgbaAt(img, 32, 24), color.NRGBA{R: 30, G: 160, B: 90, A: 255}, 3)
}

func TestTranscodeAVIFPhonePhotoSizeTranscodes(t *testing.T) {
	out, mimeType, err := TranscodeAVIF(boundedContext(t), readTestdata(t, "still-4032x3024-10bit-444.avif"), generousMaxBytes)
	if err != nil {
		t.Fatalf("TranscodeAVIF: %v", err)
	}
	if mimeType != "image/jpeg" {
		t.Fatalf("mimeType = %q, want image/jpeg", mimeType)
	}
	img := decodeJPEGOutput(t, out)
	assertDimensions(t, img, 4032, 3024)
	assertColourNear(t, "centre pixel", nrgbaAt(img, 2016, 1512), color.NRGBA{R: 50, G: 100, B: 200, A: 255}, 6)
}

// The budget is 64 MiB + 2 × file bytes + 40 × declared pixels, at most 1 GiB.
func TestDecoderMemoryBudget(t *testing.T) {
	tests := []struct {
		name                      string
		fileBytes, declaredPixels int64
		want                      uint64
	}{
		{name: "one pixel", fileBytes: 1000, declaredPixels: 1, want: 67110904},
		{name: "4032x3024 photo", fileBytes: 500000, declaredPixels: 12192768, want: 555819584},
		{name: "40 million pixels reach the 1 GiB ceiling", fileBytes: 1000, declaredPixels: 40000000, want: 1073741824},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if got := decoderMemoryBudget(test.fileBytes, test.declaredPixels); got != test.want {
				t.Fatalf("decoderMemoryBudget(%d, %d) = %d, want %d", test.fileBytes, test.declaredPixels, got, test.want)
			}
		})
	}
}

func TestDecoderMemoryGrowsInPlaceUpToItsBudget(t *testing.T) {
	memory := newDecoderMemory(128 << 10)

	initial := memory.Reallocate(64 << 10)
	if len(initial) != 64<<10 {
		t.Fatalf("Reallocate(64 KiB) returned %d bytes, want 65536", len(initial))
	}
	for index, value := range initial {
		if value != 0 {
			t.Fatalf("Reallocate(64 KiB): byte %d = %d, want 0", index, value)
		}
	}
	initial[1000] = 0xab

	grown := memory.Reallocate(128 << 10)
	if len(grown) != 128<<10 {
		t.Fatalf("Reallocate(128 KiB) returned %d bytes, want 131072", len(grown))
	}
	if grown[1000] != 0xab {
		t.Errorf("after growth: byte 1000 = %#x, want 0xab", grown[1000])
	}
	if &grown[0] != &initial[0] {
		t.Errorf("growth moved the memory, want the same backing address")
	}

	if over := memory.Reallocate(192 << 10); over != nil {
		t.Errorf("Reallocate(192 KiB) over a 128 KiB budget returned %d bytes, want nil", len(over))
	}
}
