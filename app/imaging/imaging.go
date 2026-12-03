// Package imaging turns an uploaded PNG into the two stored variants
// (full size and thumbnail), both encoded as WebP (design decision D6).
package imaging

import (
	"bytes"
	"errors"
	"fmt"
	"image"
	"image/png"

	"github.com/gen2brain/webp"
	"golang.org/x/image/draw"
)

// ThumbMaxSide is the longest side of a thumbnail in pixels.
const ThumbMaxSide = 256

// Quality settings for the WebP encoder.
const (
	FullQuality  = 85
	ThumbQuality = 75
)

// ContentType is the MIME type of every stored variant.
const ContentType = "image/webp"

// ErrNotSmaller is returned when the thumbnail is not strictly smaller than
// the full image, which the submission contract requires.
var ErrNotSmaller = errors.New("imaging: thumbnail is not smaller than full image")

// Variants holds the encoded bytes of both sizes.
type Variants struct {
	Full  []byte
	Thumb []byte
}

// Transcode decodes PNG bytes and returns WebP-encoded full and thumb variants.
func Transcode(pngBytes []byte) (Variants, error) {
	src, err := png.Decode(bytes.NewReader(pngBytes))
	if err != nil {
		return Variants{}, fmt.Errorf("imaging: decode png: %w", err)
	}

	full, err := encode(src, FullQuality)
	if err != nil {
		return Variants{}, err
	}

	thumb, err := encode(resize(src, ThumbMaxSide), ThumbQuality)
	if err != nil {
		return Variants{}, err
	}

	// Tiny inputs can already be smaller than a thumbnail; shrink further
	// (half the size, lower quality) until the thumb is strictly smaller.
	side := ThumbMaxSide
	for len(thumb) >= len(full) {
		side /= 2
		if side < 1 {
			return Variants{}, ErrNotSmaller
		}
		thumb, err = encode(resize(src, side), 40)
		if err != nil {
			return Variants{}, err
		}
	}

	return Variants{Full: full, Thumb: thumb}, nil
}

// resize scales img so its longest side is at most maxSide, keeping the
// aspect ratio. A smaller image is returned unchanged.
func resize(img image.Image, maxSide int) image.Image {
	b := img.Bounds()
	w, h := b.Dx(), b.Dy()
	if w <= maxSide && h <= maxSide {
		return img
	}
	nw, nh := maxSide, maxSide
	if w > h {
		nh = max(1, h*maxSide/w)
	} else {
		nw = max(1, w*maxSide/h)
	}
	dst := image.NewRGBA(image.Rect(0, 0, nw, nh))
	draw.CatmullRom.Scale(dst, dst.Bounds(), img, b, draw.Src, nil)
	return dst
}

func encode(img image.Image, quality int) ([]byte, error) {
	var buf bytes.Buffer
	if err := webp.Encode(&buf, img, webp.Options{Quality: quality}); err != nil {
		return nil, fmt.Errorf("imaging: encode webp: %w", err)
	}
	return buf.Bytes(), nil
}
