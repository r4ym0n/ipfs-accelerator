// Fixed PNG/JPEG fixtures only. Box reduction with alpha weighted colors.
package main

/*
#cgo LDFLAGS: -lwebp
#include <stdint.h>
#include <stddef.h>
extern size_t WebPEncodeRGBA(const uint8_t*, int, int, int, float, uint8_t**);
extern void WebPFree(void*);
*/
import "C"
import (
	"bytes"
	"crypto/sha256"
	"fmt"
	"image"
	_ "image/jpeg"
	_ "image/png"
	"os"
	"sort"
	"time"
	"unsafe"
)

func makeSmall(im image.Image, w int) []byte {
	W, H := im.Bounds().Dx(), im.Bounds().Dy()
	h := (H*w + W/2) / W
	buf := make([]byte, w*h*4)
	for y := 0; y < h; y++ {
		for x := 0; x < w; x++ {
			var a, r, g, b, n uint64
			for j := y * H / h; j < (y+1)*H/h; j++ {
				for i := x * W / w; i < (x+1)*W/w; i++ {
					R, G, B, A := im.At(i, j).RGBA()
					r += uint64(R)
					g += uint64(G)
					b += uint64(B)
					a += uint64(A)
					n++
				}
			}
			k := 4 * (y*w + x)
			if a > 0 {
				buf[k] = byte(r * 255 / a)
				buf[k+1] = byte(g * 255 / a)
				buf[k+2] = byte(b * 255 / a)
				buf[k+3] = byte(a / n / 257)
			}
		}
	}
	var out *C.uint8_t
	sz := C.WebPEncodeRGBA((*C.uint8_t)(&buf[0]), C.int(w), C.int(h), C.int(4*w), 75, &out)
	if sz == 0 {
		panic("webp")
	}
	defer C.WebPFree(unsafe.Pointer(out))
	return C.GoBytes(unsafe.Pointer(out), C.int(sz))
}
func main() {
	for i, want := range []string{"cf5decd9ce02aad6553e75defde45ab2fdd635170621d98877add50a62458c65", "b8f5c0a587ca2778a3f21e16f9003283bbb2a2cc4870d3a38db3fbaedf718329", "dca6f5d9b27072c8f12c2f39fb7ebfafffecb1b19778d791d954a09daed86a6f", "39d03a87a03a322d244dd027d26a35837be5042bdf4ad3b4d5124b51e1764761"} {
		data, err := os.ReadFile(fmt.Sprintf("runs/r166/%d.full", i+1))
		if err != nil {
			panic(err)
		}
		var times []time.Duration
		var small []byte
		for j := 0; j < 6; j++ {
			start := time.Now()
			if fmt.Sprintf("%x", sha256.Sum256(data)) != want {
				panic("sha")
			}
			im, _, err := image.Decode(bytes.NewReader(data))
			if err != nil {
				panic(err)
			}
			small = makeSmall(im, 64)
			makeSmall(im, 128)
			if j > 0 {
				times = append(times, time.Since(start))
			}
		}
		sort.Slice(times, func(i, j int) bool { return times[i] < times[j] })
		fmt.Println(i+1, times[2], len(small))
		if err := os.WriteFile(fmt.Sprintf("runs/r170/%d.webp", i+1), small, 0600); err != nil {
			panic(err)
		}
	}
}
