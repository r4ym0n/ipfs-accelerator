package control

import "testing"

func TestImagePathRefNormalizesBoundedUnixFSPath(t *testing.T) {
	rootCID := "QmPyiCR3tqeWxco6Ks6yHVWwgFtVXtBePnvqt2hiSpbVWB"
	got := ImagePathRef("ipfs://" + rootCID + "/dir/hello%20world.png")
	want := "ipfs://" + rootCID + "/dir/hello%20world.png"
	if got != want {
		t.Fatalf("got %q want %q", got, want)
	}
	if ImagePathRef("ipfs://"+rootCID+"/../icon.png") != "" {
		t.Fatal("parent traversal accepted")
	}
	if ImagePathRef("ipfs://"+rootCID+"/dir%2ficon.png") != "" {
		t.Fatal("encoded slash accepted")
	}
	if ImagePathRef("ipfs://"+testImageCID+"/icon.png") != "" {
		t.Fatal("raw CID accepted as directory root")
	}
}

func TestSupportedImageRef(t *testing.T) {
	if got := SupportedImageRef("ipfs://" + testImageCID); got != "ipfs://"+testImageCID {
		t.Fatalf("raw root=%q", got)
	}
	if got := SupportedImageRef("https://cdn.example.com/a.png"); got != "" {
		t.Fatalf("external URL accepted: %q", got)
	}
}

func TestCIDIdentityAndImageKey(t *testing.T) {
	if CIDIdentityKey(testImageCID) == "" {
		t.Fatal("missing identity key")
	}
	if ImageKey("ipfs://"+testImageCID) != "cid:"+testImageCID {
		t.Fatal("unexpected root image key")
	}
}
