// Package media converts remote images into formats the Coves lexicons
// accept. Coves blob slots take png, jpeg, webp and gif only, while some
// Lemmy instances (lemmy.zip among them) serve their pictures as AVIF, so a
// bridged post would otherwise lose its images. FitStill shrinks a still
// JPEG, PNG, GIF or WebP that is over its blob slot's byte cap until it
// fits, so a large picture is stored smaller rather than dropped.
//
// AVIF is decoded by libavif compiled to WASM (see libavif/README.md), so a
// bug in the decoder stays inside the WASM sandbox instead of the process.
// Each decode runs in a fresh instance whose memory has a fixed budget: 64
// MiB, plus twice the file size, plus 40 bytes per declared pixel, and never
// more than 1 GiB. A file that needs more is refused with ErrUndecodable. The
// other formats use the standard library's decoders and
// golang.org/x/image/webp. Only one decode runs at a time, AVIF or FitStill,
// because a decode cannot be cancelled once started and can briefly use more
// than a gigabyte of memory.
//
// A transcode or fit waits at most decodeSlotWait for that slot and then gives up
// with ErrDecoderBusy. Transcodes run inside the ingest workers (four, each
// on a two-minute lease); a hostile instance posting many large AVIFs must
// not leave every worker queued on the one slot until its lease expires,
// which would retry and eventually poison unrelated events.
//
// Known limits:
//   - A file whose frame is much larger than its declared size is refused:
//     the frame does not fit the budget for that size. So is an image that
//     needs over 1 GiB, such as a 10-bit 4:4:4 one with film grain close to
//     the 40-million-pixel cap.
//   - No colour management: ICC profiles and wide-gamut primaries are not
//     converted to sRGB. This applies to FitStill output too, so a fitted
//     Display P3 photo loses its profile and shows slightly desaturated.
//   - A transcoded AVIF must fit the slot's byte cap. One that re-encodes
//     larger (a big translucent PNG, or a 4096px avatar over 1 MB) is
//     omitted, not retried at a smaller size as FitStill does.
//   - FitStill refuses animated GIF, WebP and APNG with ErrAnimated rather
//     than keep one frame, so animated media over its slot's cap is
//     omitted. Its output is JPEG or PNG; Go has no WebP encoder.
//   - The WASM module's stdout and stderr are the process's, so dav1d and
//     libavif diagnostics may appear in the logs unstructured.
package media

import (
	"bytes"
	"context"
	_ "embed"
	"encoding/binary"
	"errors"
	"fmt"
	"image"
	"image/jpeg"
	"image/png"
	"runtime/debug"
	"time"

	"golang.org/x/image/draw"
)

const (
	// maxDeclaredSide and maxDeclaredPixels bound the size a file declares.
	// At 40 million pixels one 8-bit RGBA image is 160 MB. An AVIF decode
	// holds one beside the decoder's memory (at most decoderMemoryLimit),
	// and scaling then adds a float64 temporary buffer.
	maxDeclaredSide   = 8192
	maxDeclaredPixels = 40_000_000
	// releaseMemoryAbovePixels: after a transcode or fit whose declared size
	// exceeds this many pixels, the dead decode buffers are returned to the
	// OS before the slot is released. Go's GC pacing would otherwise let a
	// second large decode stack on the first's garbage.
	releaseMemoryAbovePixels = 4_000_000
	// maxOutputLongEdge caps the stored image's long edge.
	maxOutputLongEdge = 4096
	jpegQuality       = 90
)

var (
	// ErrImageTooLarge: the declared dimensions exceed the decode caps, so
	// the image was rejected before any pixel was decoded.
	ErrImageTooLarge = errors.New("media: image too large")
	// ErrUndecodable: the bytes are not a decodable image of the expected
	// type, including a decoder panic on crafted input.
	ErrUndecodable = errors.New("media: undecodable image")
	// ErrEncodedTooLarge: the re-encoded image exceeds the caller's byte cap.
	ErrEncodedTooLarge = errors.New("media: encoded image too large")
	// ErrDecoderBusy: no decode slot came free within decodeSlotWait.
	ErrDecoderBusy = errors.New("media: decoder busy")

	// decodeSlots holds one token per decode allowed to run at once.
	decodeSlots = make(chan struct{}, 1)
	// decodeSlotWait bounds how long a transcode waits for a decode slot,
	// whatever the caller's deadline, so that slot contention costs an
	// ingest worker seconds rather than its whole lease (see the package
	// doc).
	decodeSlotWait = 5 * time.Second
)

// sampleAVIF is an opaque 8x8 image.
//
//go:embed libavif/sample.avif
var sampleAVIF []byte

// CheckDecoder transcodes a tiny embedded AVIF and returns an error if that
// fails. Run it at startup: the WASM module is compiled on first use, and if
// that fails every AVIF is undecodable. The check also moves the roughly
// half-second compile out of the first ingest.
func CheckDecoder(ctx context.Context) error {
	if _, _, err := TranscodeAVIF(ctx, sampleAVIF, 1_000_000); err != nil {
		return fmt.Errorf("media: decoder check: %w", err)
	}
	return nil
}

// TranscodeAVIF decodes the first frame of an AVIF (applying its rotation and
// mirroring), scales it so the long edge is at most 4096 pixels, and encodes
// it as PNG when any pixel is not fully opaque, otherwise as JPEG. It returns
// the encoded bytes and their mime type. maxBytes caps the encoded output.
//
// It first waits for the single process-wide decode slot, giving up after
// decodeSlotWait with ErrDecoderBusy, or earlier with ctx's error. Other
// errors wrap ErrImageTooLarge, ErrUndecodable or ErrEncodedTooLarge.
func TranscodeAVIF(ctx context.Context, data []byte, maxBytes int64) ([]byte, string, error) {
	if err := acquireDecodeSlot(ctx); err != nil {
		return nil, "", err
	}
	defer func() { <-decodeSlots }()
	// select picks at random when the slot is free and ctx is already done,
	// so check again: a cancelled caller must never start a decode.
	if err := ctx.Err(); err != nil {
		return nil, "", fmt.Errorf("media: cancelled before decoding: %w", err)
	}

	header, err := readAVIFHeader(data)
	if err != nil {
		return nil, "", err
	}
	if header.width == 0 || header.height == 0 {
		return nil, "", fmt.Errorf("%w: declared dimensions %dx%d", ErrUndecodable, header.width, header.height)
	}
	if header.width > maxDeclaredSide || header.height > maxDeclaredSide || header.pixels() > maxDeclaredPixels {
		return nil, "", fmt.Errorf("%w: declared dimensions %dx%d", ErrImageTooLarge, header.width, header.height)
	}

	out, mimeType, err := decodeAndEncode(data, header)
	if header.pixels() > releaseMemoryAbovePixels {
		debug.FreeOSMemory()
	}
	if err != nil {
		return nil, "", err
	}
	if int64(len(out)) > maxBytes {
		return nil, "", fmt.Errorf("%w: %d bytes as %s, limit %d", ErrEncodedTooLarge, len(out), mimeType, maxBytes)
	}
	return out, mimeType, nil
}

// acquireDecodeSlot takes a decode slot, giving up after decodeSlotWait with
// ErrDecoderBusy or when ctx is done with ctx's error.
func acquireDecodeSlot(ctx context.Context) error {
	timer := time.NewTimer(decodeSlotWait)
	defer timer.Stop()
	select {
	case decodeSlots <- struct{}{}:
		return nil
	case <-timer.C:
		return fmt.Errorf("%w: no decode slot free after %s", ErrDecoderBusy, decodeSlotWait)
	case <-ctx.Done():
		return fmt.Errorf("media: waiting for a decode slot: %w", ctx.Err())
	}
}

// decodeAndEncode decodes the first frame and encodes it for storage. The
// decoded image lives only inside this call, so once it returns the decode
// buffers are garbage the caller can hand back to the OS.
func decodeAndEncode(data []byte, header avifHeader) ([]byte, string, error) {
	decoded, opaque, err := decodeAVIF(data, header)
	if err != nil {
		return nil, "", err
	}
	// Turned after scaling, so the turned copy is of the smaller image.
	scaled := scaleToLongEdge(decoded, maxOutputLongEdge)
	return encode(applyOrientation(scaled, avifOrientation(data)), opaque)
}

// scaleToLongEdge returns img as 8-bit RGBA with its long edge capped at
// longEdge; the short side is rounded half up and never below 1. Smaller
// images are never upscaled, and an *image.RGBA that needs no scaling is
// returned unchanged. Anything else (a 16-bit PNG's *image.RGBA64, say) is
// converted, so the PNG encoder never writes 16 bits per channel.
func scaleToLongEdge(img image.Image, longEdge int) *image.RGBA {
	bounds := img.Bounds()
	width, height := bounds.Dx(), bounds.Dy()
	sourceLongEdge := max(width, height)
	if sourceLongEdge <= longEdge {
		if rgba, ok := img.(*image.RGBA); ok {
			return rgba
		}
		converted := image.NewRGBA(image.Rect(0, 0, width, height))
		draw.Draw(converted, converted.Bounds(), img, bounds.Min, draw.Src)
		return converted
	}
	shortSide := func(side int) int {
		return max(1, (2*side*longEdge+sourceLongEdge)/(2*sourceLongEdge))
	}
	targetWidth, targetHeight := longEdge, longEdge
	if width > height {
		targetHeight = shortSide(height)
	} else {
		targetWidth = shortSide(width)
	}
	scaled := image.NewRGBA(image.Rect(0, 0, targetWidth, targetHeight))
	draw.CatmullRom.Scale(scaled, scaled.Bounds(), img, bounds, draw.Src, nil)
	return scaled
}

// isOpaque reports whether every pixel is fully opaque. The standard image
// types answer this directly; any other type counts as translucent so its
// alpha is kept.
func isOpaque(img image.Image) bool {
	opaque, ok := img.(interface{ Opaque() bool })
	return ok && opaque.Opaque()
}

// encode writes img as JPEG when it is opaque, else as PNG.
func encode(img image.Image, opaque bool) ([]byte, string, error) {
	mimeType, encoder := "image/png", encodePNG
	if opaque {
		mimeType, encoder = "image/jpeg", func(img image.Image) ([]byte, error) { return encodeJPEG(img, jpegQuality) }
	}
	out, err := encoder(img)
	if err != nil {
		return nil, "", err
	}
	return out, mimeType, nil
}

func encodeJPEG(img image.Image, quality int) ([]byte, error) {
	var buffer bytes.Buffer
	if err := jpeg.Encode(&buffer, img, &jpeg.Options{Quality: quality}); err != nil {
		return nil, fmt.Errorf("media: encoding JPEG: %w", err)
	}
	return buffer.Bytes(), nil
}

func encodePNG(img image.Image) ([]byte, error) {
	var buffer bytes.Buffer
	if err := png.Encode(&buffer, img); err != nil {
		return nil, fmt.Errorf("media: encoding PNG: %w", err)
	}
	return buffer.Bytes(), nil
}

// IsAVIF reports whether data opens with an ISOBMFF ftyp box whose major
// brand or one of whose compatible brands is avif (still) or avis
// (sequence). Compatible brands are read only within the box's declared
// size, and only when the whole box is present.
func IsAVIF(data []byte) bool {
	if len(data) < 12 || string(data[4:8]) != "ftyp" {
		return false
	}
	if isAVIFBrand(data[8:12]) {
		return true
	}
	// Box header (size, type), major brand, minor version, then 4-byte
	// compatible brands up to the declared size.
	const compatibleBrandsStart = 16
	declaredSize := int64(binary.BigEndian.Uint32(data[0:4]))
	if declaredSize < compatibleBrandsStart || declaredSize > int64(len(data)) {
		return false
	}
	for offset := compatibleBrandsStart; offset+4 <= int(declaredSize); offset += 4 {
		if isAVIFBrand(data[offset : offset+4]) {
			return true
		}
	}
	return false
}

func isAVIFBrand(brand []byte) bool {
	return string(brand) == "avif" || string(brand) == "avis"
}
