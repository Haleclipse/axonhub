// 职责: 图片合计过大时，把 PNG 截图转成 JPEG 再发，避免请求超过 Devin 的单次上限。
// 关联文件:
//   llm/transformer/devin/request.go
//   llm/transformer/devin/outbound.go
// 注意事项:
//   客户端每轮都重发整段对话，同一张图每次压出来的结果必须相同，否则前缀变化、缓存整段不命中；所以质量固定，不按总大小调整。
//   长宽不变，模型看到的坐标不变。JPEG 没有透明度，透明处按白底合成。

package devin

import (
	"bytes"
	"crypto/sha256"
	"encoding/base64"
	"image"
	"image/color"
	"image/draw"
	"image/jpeg"
	"image/png"
	"sync"
)

const (
	// imageShrinkThreshold is the total base64 size above which PNG images are re-encoded.
	imageShrinkThreshold = 22 * 1024 * 1024
	// maxWireRequestBytes is the largest request Devin accepts; larger ones fail with "internal error".
	maxWireRequestBytes = 32 * 1024 * 1024

	minShrinkImageBytes  = 200 * 1024
	shrinkJPEGQuality    = 85
	maxShrinkImageSide   = 16_384
	maxShrinkImagePixels = 64 * 1024 * 1024
	shrinkCacheBytes     = 64 * 1024 * 1024
	shrinkCacheOverhead  = 256
)

// shrunkImages caches re-encoded images by content; an empty value means "send as is".
var shrunkImages = &shrinkCache{entries: make(map[[sha256.Size]byte]shrinkEntry)}

type shrinkEntry struct {
	data string
	used uint64
}

type shrinkCache struct {
	mu      sync.Mutex
	entries map[[sha256.Size]byte]shrinkEntry
	bytes   int
	clock   uint64
}

func (c *shrinkCache) get(key [sha256.Size]byte) (string, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	entry, ok := c.entries[key]
	if ok {
		c.clock++
		entry.used = c.clock
		c.entries[key] = entry
	}
	return entry.data, ok
}

func (c *shrinkCache) put(key [sha256.Size]byte, data string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if old, ok := c.entries[key]; ok {
		c.bytes -= len(old.data) + shrinkCacheOverhead
	}
	c.clock++
	c.entries[key] = shrinkEntry{data: data, used: c.clock}
	c.bytes += len(data) + shrinkCacheOverhead
	for c.bytes > shrinkCacheBytes && len(c.entries) > 1 {
		var oldest [sha256.Size]byte
		oldestUsed := c.clock + 1
		for k, entry := range c.entries {
			if entry.used < oldestUsed {
				oldest, oldestUsed = k, entry.used
			}
		}
		c.bytes -= len(c.entries[oldest].data) + shrinkCacheOverhead
		delete(c.entries, oldest)
	}
}

// shrinkImages re-encodes large PNG images as JPEG when all images together exceed threshold.
func shrinkImages(turns []Turn, threshold int) {
	total := 0
	for i := range turns {
		for _, img := range turns[i].Images {
			total += len(img.Data)
		}
	}
	if total <= threshold {
		return
	}
	for i := range turns {
		for j := range turns[i].Images {
			img := &turns[i].Images[j]
			if img.MIME != "image/png" || len(img.Data) < minShrinkImageBytes {
				continue
			}
			key := sha256.Sum256([]byte(img.Data))
			small, ok := shrunkImages.get(key)
			if !ok {
				small = pngToJPEG(img.Data)
				shrunkImages.put(key, small)
			}
			if small != "" {
				img.Data, img.MIME = small, "image/jpeg"
			}
		}
	}
}

// pngToJPEG returns "" when the image cannot be decoded or saves less than a fifth.
func pngToJPEG(data string) string {
	raw, err := base64.StdEncoding.DecodeString(data)
	if err != nil {
		return ""
	}
	cfg, err := png.DecodeConfig(bytes.NewReader(raw))
	if err != nil || cfg.Width > maxShrinkImageSide || cfg.Height > maxShrinkImageSide || cfg.Width*cfg.Height > maxShrinkImagePixels {
		return ""
	}
	src, err := png.Decode(bytes.NewReader(raw))
	if err != nil {
		return ""
	}
	flat := image.NewRGBA(src.Bounds())
	draw.Draw(flat, flat.Bounds(), image.NewUniform(color.White), image.Point{}, draw.Src)
	draw.Draw(flat, flat.Bounds(), src, src.Bounds().Min, draw.Over)
	var out bytes.Buffer
	if err := jpeg.Encode(&out, flat, &jpeg.Options{Quality: shrinkJPEGQuality}); err != nil {
		return ""
	}
	encoded := base64.StdEncoding.EncodeToString(out.Bytes())
	if len(encoded) > len(data)/10*8 {
		return ""
	}
	return encoded
}
