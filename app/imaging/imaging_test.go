package imaging

import (
	"bytes"
	"image"
	"image/color"
	"image/png"
	"math/rand"
	"testing"

	"github.com/gen2brain/webp"
)

// noisyPNG mirrors haystack_check.py's make_png: random RGB pixels that are
// hard to compress, so the thumbnail must be clearly smaller.
func noisyPNG(t *testing.T, w, h int, seed int64) []byte {
	t.Helper()
	rnd := rand.New(rand.NewSource(seed))
	img := image.NewRGBA(image.Rect(0, 0, w, h))
	for y := 0; y < h; y++ {
		for x := 0; x < w; x++ {
			img.Set(x, y, color.RGBA{uint8(rnd.Intn(256)), uint8(rnd.Intn(256)), uint8(rnd.Intn(256)), 255})
		}
	}
	var buf bytes.Buffer
	if err := png.Encode(&buf, img); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func TestTranscode(t *testing.T) {
	cases := []struct{ w, h int }{
		{256, 256}, // haystack_check roundtrip size
		{128, 128}, // haystack_check bulk size (already below ThumbMaxSide)
		{1024, 600},
		{3, 2},
	}
	for _, c := range cases {
		v, err := Transcode(noisyPNG(t, c.w, c.h, 1))
		if err != nil {
			t.Fatalf("%dx%d: %v", c.w, c.h, err)
		}
		if len(v.Thumb) >= len(v.Full) {
			t.Fatalf("%dx%d: thumb %d B not smaller than full %d B", c.w, c.h, len(v.Thumb), len(v.Full))
		}
		for name, b := range map[string][]byte{"full": v.Full, "thumb": v.Thumb} {
			if _, err := webp.Decode(bytes.NewReader(b)); err != nil {
				t.Fatalf("%dx%d %s is not valid WebP: %v", c.w, c.h, name, err)
			}
		}
		t.Logf("%dx%d: full %d B, thumb %d B", c.w, c.h, len(v.Full), len(v.Thumb))
	}
}

func TestTranscodeRejectsNonPNG(t *testing.T) {
	if _, err := Transcode([]byte("not a png")); err == nil {
		t.Fatal("expected an error for non-PNG input")
	}
}
