package main

import (
	"strings"
	"testing"
	"time"
)

const signedMediaURL = "https://mmg.whatsapp.net/v/t62.7119-24/828495199_4637193233197922_1258339703100954425_n.enc" +
	"?ccb=11-4&oh=01_Q5Aa6QErnKuNivvW7T5dIbJsoOfdVtszDjEhfFnUhmCGzg9Mng&oe=6B484503&_nc_sid=5e03e0&mms3=true"

// whatsmeow appends "&hash=…&mms-type=…" to the direct path, so the signed query string of the
// stored URL has to survive: without it the CDN answers 403 and no media can ever be downloaded.
func TestExtractDirectPathFromURLKeepsSignedQuery(t *testing.T) {
	want := "/v/t62.7119-24/828495199_4637193233197922_1258339703100954425_n.enc" +
		"?ccb=11-4&oh=01_Q5Aa6QErnKuNivvW7T5dIbJsoOfdVtszDjEhfFnUhmCGzg9Mng&oe=6B484503&_nc_sid=5e03e0&mms3=true"

	if got := extractDirectPathFromURL(signedMediaURL); got != want {
		t.Fatalf("direct path lost its signature query string:\n got: %s\nwant: %s", got, want)
	}
}

func TestExtractDirectPathFromURLWithoutQuery(t *testing.T) {
	if got, want := extractDirectPathFromURL("https://mmg.whatsapp.net/v/t62/x.enc"), "/v/t62/x.enc"; got != want {
		t.Fatalf("got %q, want %q", got, want)
	}
}

func TestExtractDirectPathFromURLRejectsUnusableInput(t *testing.T) {
	for _, input := range []string{"", "not-a-url", "mmg.whatsapp.net/v/t62/x.enc"} {
		if got := extractDirectPathFromURL(input); got != "" {
			t.Fatalf("extractDirectPathFromURL(%q) = %q, want empty", input, got)
		}
	}
}

// Names must come from the message, not from storage time: history sync re-stores the same
// message and two attachments received in the same second must not share a path.
func TestMediaFilenameUsesMessageTimeAndID(t *testing.T) {
	received := time.Date(2026, 12, 15, 15, 18, 55, 0, time.UTC)

	first := mediaFilename("image", ".jpg", received, "3EB0FC6D3C3891EF15B03D")
	second := mediaFilename("image", ".jpg", received, "3EB073C77506B22D072A01")

	if first == second {
		t.Fatalf("two messages stored in the same second produced the same name: %s", first)
	}
	if want := "image_20261215_151855_3EB0FC6D3C38.jpg"; first != want {
		t.Fatalf("got %s, want %s", first, want)
	}
}

func TestMediaFilenameFallsBackWhenTimestampMissing(t *testing.T) {
	if got := mediaFilename("document", "", time.Time{}, ""); !strings.HasPrefix(got, "document_") {
		t.Fatalf("expected a document prefix, got %q", got)
	}
}
