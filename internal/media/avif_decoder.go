package media

import (
	"bytes"
	"compress/gzip"
	"context"
	_ "embed"
	"errors"
	"fmt"
	"image"
	"io"
	"os"
	"sync"

	"github.com/tetratelabs/wazero"
	"github.com/tetratelabs/wazero/api"
	"github.com/tetratelabs/wazero/experimental"
	"github.com/tetratelabs/wazero/imports/wasi_snapshot_preview1"
)

// libavifCompressed is the libavif build of github.com/gen2brain/avif v0.6.0.
// The code that calls it is adapted from that module's avif_wazero.go (MIT,
// see libavif/LICENSE.gen2brain-avif).
//
//go:embed libavif/avif.wasm.gz
var libavifCompressed []byte

type compiledDecoder struct {
	runtime wazero.Runtime
	module  wazero.CompiledModule
}

// loadDecoder compiles the libavif module once, on first use.
var loadDecoder = sync.OnceValues(func() (compiledDecoder, error) {
	reader, err := gzip.NewReader(bytes.NewReader(libavifCompressed))
	if err != nil {
		return compiledDecoder{}, fmt.Errorf("decompressing libavif: %w", err)
	}
	binary, err := io.ReadAll(reader)
	if err != nil {
		return compiledDecoder{}, fmt.Errorf("decompressing libavif: %w", err)
	}
	const wasmPageBytes = 64 << 10
	ctx := context.Background()
	runtime := wazero.NewRuntimeWithConfig(ctx, wazero.NewRuntimeConfig().
		WithCoreFeatures(api.CoreFeaturesV2|experimental.CoreFeaturesThreads).
		WithMemoryLimitPages(decoderMemoryLimit/wasmPageBytes))
	module, err := runtime.CompileModule(ctx, binary)
	if err != nil {
		return compiledDecoder{}, fmt.Errorf("compiling libavif: %w", err)
	}
	if _, err := wasi_snapshot_preview1.Instantiate(ctx, runtime); err != nil {
		return compiledDecoder{}, fmt.Errorf("instantiating WASI: %w", err)
	}
	return compiledDecoder{runtime: runtime, module: module}, nil
})

// avifHeader is what libavif reports about a file before decoding a frame.
// For an image sequence it describes the track, not the primary item.
type avifHeader struct {
	width, height, depth uint32
}

func (h avifHeader) pixels() int64 {
	return int64(h.width) * int64(h.height)
}

// readAVIFHeader parses the file without decoding a frame. Every error wraps
// ErrUndecodable.
func readAVIFHeader(data []byte) (header avifHeader, err error) {
	err = withDecoder(data, 0, func(decoder *avifDecoder) error {
		header, err = decoder.decode(true, 0, 0)
		return err
	})
	return header, err
}

// decodeAVIF decodes the first frame of a file whose header is header. The
// image is 8-bit premultiplied RGBA without the file's rotation or mirroring
// applied; opaque is read at the file's full bit depth. Every error wraps
// ErrUndecodable.
func decodeAVIF(data []byte, header avifHeader) (img *image.RGBA, opaque bool, err error) {
	err = withDecoder(data, header.pixels(), func(decoder *avifDecoder) error {
		img, opaque, err = decoder.firstFrame(header)
		return err
	})
	if err != nil {
		return nil, false, err
	}
	return img, opaque, nil
}

// avifDecoder is one instance of the libavif module holding one file.
type avifDecoder struct {
	module     api.Module
	fileAt     uint32
	fileLength int
}

// withDecoder calls use with a fresh decoder holding data, limited to the
// memory budget for declaredPixels, and closes it. An error or a panic
// becomes ErrUndecodable. use must not keep any slice of the decoder's
// memory.
func withDecoder(data []byte, declaredPixels int64, use func(*avifDecoder) error) (err error) {
	defer func() {
		if recovered := recover(); recovered != nil {
			err = fmt.Errorf("%w: decoder panic: %v", ErrUndecodable, recovered)
		} else if err != nil {
			err = fmt.Errorf("%w: %w", ErrUndecodable, err)
		}
	}()
	compiled, err := loadDecoder()
	if err != nil {
		return err
	}
	budget := decoderMemoryBudget(int64(len(data)), declaredPixels)
	ctx := experimental.WithMemoryAllocator(context.Background(), experimental.MemoryAllocatorFunc(
		func(_, _ uint64) experimental.LinearMemory { return newDecoderMemory(budget) }))
	module, err := compiled.runtime.InstantiateModule(ctx, compiled.module,
		wazero.NewModuleConfig().WithName("").WithStdout(os.Stdout).WithStderr(os.Stderr))
	if err != nil {
		return fmt.Errorf("instantiating libavif: %w", err)
	}
	defer func() { _ = module.Close(context.Background()) }()

	decoder := &avifDecoder{module: module, fileLength: len(data)}
	if decoder.fileAt, err = decoder.allocate(len(data)); err != nil {
		return err
	}
	if !module.Memory().Write(decoder.fileAt, data) {
		return errOutsideMemory
	}
	return use(decoder)
}

var errOutsideMemory = errors.New("address outside the decoder's memory")

// call runs an exported function that returns one 32-bit value.
func (d *avifDecoder) call(name string, arguments ...uint64) (uint32, error) {
	results, err := d.module.ExportedFunction(name).Call(context.Background(), arguments...)
	if err != nil {
		return 0, fmt.Errorf("calling %s: %w", name, err)
	}
	return api.DecodeU32(results[0]), nil
}

// allocate reserves size bytes, which stay reserved until the decoder closes.
func (d *avifDecoder) allocate(size int) (uint32, error) {
	address, err := d.call("malloc", uint64(size))
	if err != nil {
		return 0, err
	}
	if address == 0 {
		return 0, fmt.Errorf("allocating %d bytes: out of memory", size)
	}
	return address, nil
}

// decode calls the module's decode, which writes the first frame's duration
// at durationAt and its pixels at pixelsAt, or neither when headerOnly.
func (d *avifDecoder) decode(headerOnly bool, durationAt, pixelsAt uint32) (avifHeader, error) {
	// Four 32-bit results: width, height, depth and frame count.
	resultsAt, err := d.allocate(16)
	if err != nil {
		return avifHeader{}, err
	}
	var headerOnlyFlag uint64
	if headerOnly {
		headerOnlyFlag = 1
	}
	const allFrames = 0
	decoded, err := d.call("decode", uint64(d.fileAt), uint64(d.fileLength), headerOnlyFlag, allFrames,
		uint64(resultsAt), uint64(resultsAt+4), uint64(resultsAt+8), uint64(resultsAt+12), uint64(durationAt), uint64(pixelsAt))
	if err != nil {
		return avifHeader{}, err
	}
	if decoded == 0 {
		return avifHeader{}, errors.New("libavif refused the file")
	}
	memory := d.module.Memory()
	width, widthOK := memory.ReadUint32Le(resultsAt)
	height, heightOK := memory.ReadUint32Le(resultsAt + 4)
	depth, depthOK := memory.ReadUint32Le(resultsAt + 8)
	if !widthOK || !heightOK || !depthOK {
		return avifHeader{}, errOutsideMemory
	}
	return avifHeader{width: width, height: height, depth: depth}, nil
}

func (d *avifDecoder) firstFrame(header avifHeader) (*image.RGBA, bool, error) {
	// Output above 8 bits is 16-bit little-endian per channel.
	bytesPerPixel := 4
	if header.depth > 8 {
		bytesPerPixel = 8
	}
	pixelsLength := int(header.pixels()) * bytesPerPixel
	pixelsAt, err := d.allocate(pixelsLength)
	if err != nil {
		return nil, false, err
	}
	// decode reports success even when the frame fails, and then leaves the
	// pixels and the duration unwritten. No duration has every bit set.
	const noDuration = ^uint64(0)
	durationAt, err := d.allocate(8)
	if err != nil {
		return nil, false, err
	}
	memory := d.module.Memory()
	if !memory.WriteUint64Le(durationAt, noDuration) {
		return nil, false, errOutsideMemory
	}
	decoded, err := d.decode(false, durationAt, pixelsAt)
	if err != nil {
		return nil, false, err
	}
	if decoded != header {
		return nil, false, fmt.Errorf("header changed from %+v to %+v", header, decoded)
	}
	duration, durationOK := memory.ReadUint64Le(durationAt)
	pixels, pixelsOK := memory.Read(pixelsAt, uint32(pixelsLength))
	if !durationOK || !pixelsOK {
		return nil, false, errOutsideMemory
	}
	if duration == noDuration {
		return nil, false, errors.New("the first frame did not decode")
	}

	img := image.NewRGBA(image.Rect(0, 0, int(header.width), int(header.height)))
	if bytesPerPixel == 4 {
		copy(img.Pix, pixels)
		return img, img.Opaque(), nil
	}
	opaque := true
	for index := range img.Pix {
		low, high := pixels[2*index], pixels[2*index+1]
		img.Pix[index] = high
		if index%4 == 3 && low&high != 0xff {
			opaque = false
		}
	}
	return img, opaque, nil
}
