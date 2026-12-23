// 职责: 验证大请求的 PNG 截图转 JPEG：阈值、结果稳定、透明处变白、解不开时保持原样与缓存淘汰。
// 关联文件:
//   llm/transformer/devin/image_shrink.go

package devin

import (
	"bytes"
	"encoding/base64"
	"image"
	"image/color"
	"image/jpeg"
	"image/png"
	"testing"

	"github.com/stretchr/testify/require"
)

// noisyPNG compresses badly, like a photo-heavy screenshot; the left half is transparent.
func noisyPNG(t *testing.T, side int, seed uint32) string {
	t.Helper()
	img := image.NewNRGBA(image.Rect(0, 0, side, side))
	for y := range side {
		for x := range side {
			seed = seed*1664525 + 1013904223
			c := color.NRGBA{R: byte(seed >> 24), G: byte(seed >> 16), B: byte(seed >> 8), A: 255}
			if x < side/2 {
				c.A = 0
			}
			img.SetNRGBA(x, y, c)
		}
	}
	var out bytes.Buffer
	require.NoError(t, png.Encode(&out, img))
	return base64.StdEncoding.EncodeToString(out.Bytes())
}

func TestShrinkImages(t *testing.T) {
	big, small := noisyPNG(t, 400, 1), noisyPNG(t, 16, 2)
	turns := func() []Turn {
		return []Turn{
			{Source: 1, Images: []WireImage{{Data: big, MIME: "image/png"}, {Data: small, MIME: "image/png"}}},
			{Source: 4, Images: []WireImage{{Data: big, MIME: "image/jpeg"}, {Data: "%%%", MIME: "image/png"}}},
		}
	}

	below := turns()
	shrinkImages(below, 100*1024*1024)
	require.Equal(t, turns(), below, "normal conversations are untouched")

	first, second := turns(), turns()
	shrinkImages(first, 1)
	shrinkImages(second, 1)
	require.Equal(t, first, second, "same image, same bytes: the cached prefix must not change")

	got := first[0].Images[0]
	require.Equal(t, "image/jpeg", got.MIME)
	require.Less(t, len(got.Data), len(big))
	raw, err := base64.StdEncoding.DecodeString(got.Data)
	require.NoError(t, err)
	img, err := jpeg.Decode(bytes.NewReader(raw))
	require.NoError(t, err)
	require.Equal(t, image.Rect(0, 0, 400, 400), img.Bounds())
	r, g, b, _ := img.At(50, 50).RGBA()
	require.Greater(t, min(r, g, b), uint32(0xF000), "transparent areas become white, not black")

	require.Equal(t, small, first[0].Images[1].Data, "small images stay")
	require.Equal(t, turns()[1], first[1], "non-PNG and undecodable images stay")
	require.Empty(t, pngToJPEG(base64.StdEncoding.EncodeToString([]byte("not a png"))))
}

func TestShrinkCacheEvictsOldest(t *testing.T) {
	c := &shrinkCache{entries: make(map[[32]byte]shrinkEntry)}
	chunk := string(make([]byte, shrinkCacheBytes/3))
	for i := range byte(4) {
		c.put([32]byte{i}, chunk)
	}
	_, ok := c.get([32]byte{0})
	require.False(t, ok)
	_, ok = c.get([32]byte{3})
	require.True(t, ok)
	require.LessOrEqual(t, c.bytes, shrinkCacheBytes)
}
