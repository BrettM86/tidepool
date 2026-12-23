package media

import (
	"image/color"
	"testing"
)

// The expected corners follow the HEIF definitions: irot turns the image
// angle × 90° anti-clockwise, then imir axis 0 exchanges top and bottom and
// axis 1 exchanges left and right.
func TestTranscodeAVIFAppliesRotationThenMirroring(t *testing.T) {
	red := color.NRGBA{R: 255, A: 255}
	green := color.NRGBA{G: 255, A: 255}
	blue := color.NRGBA{B: 255, A: 255}
	yellow := color.NRGBA{R: 255, G: 255, A: 255}

	quadrants := uniformImage(80, 40, red)
	for y := range 40 {
		for x := range 80 {
			switch {
			case x >= 40 && y < 20:
				quadrants.SetNRGBA(x, y, green)
			case x < 40 && y >= 20:
				quadrants.SetNRGBA(x, y, blue)
			case x >= 40 && y >= 20:
				quadrants.SetNRGBA(x, y, yellow)
			}
		}
	}
	upright := encodeAVIF(t, quadrants, losslessOptions)

	const noMirroring = -1
	tests := []struct {
		name                                       string
		angle                                      byte
		mirrorAxis                                 int
		wantWidth, wantHeight                      int
		topLeft, topRight, bottomLeft, bottomRight color.NRGBA
	}{
		{"angle 0", 0, noMirroring, 80, 40, red, green, blue, yellow},
		{"angle 0 axis 0", 0, 0, 80, 40, blue, yellow, red, green},
		{"angle 0 axis 1", 0, 1, 80, 40, green, red, yellow, blue},
		{"angle 1", 1, noMirroring, 40, 80, green, yellow, red, blue},
		{"angle 1 axis 0", 1, 0, 40, 80, red, blue, green, yellow},
		{"angle 1 axis 1", 1, 1, 40, 80, yellow, green, blue, red},
		{"angle 2", 2, noMirroring, 80, 40, yellow, blue, green, red},
		{"angle 2 axis 0", 2, 0, 80, 40, green, red, yellow, blue},
		{"angle 2 axis 1", 2, 1, 80, 40, blue, yellow, red, green},
		{"angle 3", 3, noMirroring, 40, 80, blue, red, yellow, green},
		{"angle 3 axis 0", 3, 0, 40, 80, yellow, green, blue, red},
		{"angle 3 axis 1", 3, 1, 40, 80, red, blue, green, yellow},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			source := withRotation(t, upright, test.angle)
			if test.mirrorAxis != noMirroring {
				source = withMirroring(t, source, byte(test.mirrorAxis))
			}

			out, mimeType, err := TranscodeAVIF(boundedContext(t), source, generousMaxBytes)
			if err != nil {
				t.Fatalf("TranscodeAVIF: %v", err)
			}
			img := decodeOutputImage(t, out, mimeType)
			assertDimensions(t, img, test.wantWidth, test.wantHeight)
			left, right := test.wantWidth/4, test.wantWidth*3/4
			top, bottom := test.wantHeight/4, test.wantHeight*3/4
			assertColourNear(t, "top left", nrgbaAt(img, left, top), test.topLeft, 8)
			assertColourNear(t, "top right", nrgbaAt(img, right, top), test.topRight, 8)
			assertColourNear(t, "bottom left", nrgbaAt(img, left, bottom), test.bottomLeft, 8)
			assertColourNear(t, "bottom right", nrgbaAt(img, right, bottom), test.bottomRight, 8)
		})
	}
}

// Property 1 is ispe, associated with item 1; property 2 is a quarter turn,
// associated with item 2; property 3 is a half turn, associated with neither.
func TestAVIFOrientationUsesOnlyThePrimaryItemsProperties(t *testing.T) {
	oneByteIndices := isoFullBox("ipma", 0, 0, uint32s(2),
		uint16s(1), []byte{1, 0x01},
		uint16s(2), []byte{1, 0x82})
	twoByteIndices := isoFullBox("ipma", 1, 1, uint32s(2),
		uint32s(1), []byte{1}, uint16s(0x0001),
		uint32s(2), []byte{1}, uint16s(0x8002))

	tests := []struct {
		name         string
		associations []byte
		primaryItem  uint16
		want         int
	}{
		{"ipma version 0, another item is turned", oneByteIndices, 1, 1},
		{"ipma version 0, the primary item is turned", oneByteIndices, 2, 8},
		{"ipma version 1, another item is turned", twoByteIndices, 1, 1},
		{"ipma version 1, the primary item is turned", twoByteIndices, 2, 8},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			data := isoFullBox("meta", 0, 0,
				isoFullBox("pitm", 0, 0, uint16s(test.primaryItem)),
				isoBox("iprp",
					isoBox("ipco",
						isoFullBox("ispe", 0, 0, uint32s(16, 16)),
						isoBox("irot", []byte{1}),
						isoBox("irot", []byte{2})),
					test.associations))

			if got := avifOrientation(data); got != test.want {
				t.Fatalf("avifOrientation = %d, want %d", got, test.want)
			}
		})
	}
}

func FuzzAVIFOrientation(f *testing.F) {
	upright := encodeAVIF(f, uniformImage(16, 16, color.NRGBA{R: 70, G: 70, B: 70, A: 255}), losslessOptions)
	f.Add(withRotation(f, upright, 1))
	f.Add(withEmptyPitm(f, upright))
	f.Add(withOverflowingLargeSize(f, upright))
	f.Add([]byte{})
	f.Fuzz(func(t *testing.T, data []byte) {
		if orientation := avifOrientation(data); orientation < 1 || orientation > 8 {
			t.Fatalf("avifOrientation = %d, want 1 to 8", orientation)
		}
	})
}
