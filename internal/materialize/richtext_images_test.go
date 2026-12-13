package materialize

import (
	"encoding/json"
	"fmt"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Inline markdown images become pending placements: each one keeps today's
// link fallback until resolveImagePlacements is told which gallery index it
// got. Every expected text, range and facet below is written by hand from the
// markdown.

// facetsJSON renders a facet list for comparison against a literal JSON string.
func facetsJSON(t *testing.T, facets []any) string {
	t.Helper()
	encoded, err := json.Marshal(facets)
	require.NoError(t, err)
	return string(encoded)
}

// resolvedFacets is resolveImagePlacements' facets, for cases that do not
// check its drop count.
func resolvedFacets(facets []any, placements []imagePlacement, galleryIndex map[int]int) []any {
	resolved, _ := resolveImagePlacements(facets, placements, galleryIndex)
	return resolved
}

// offerAll maps every returned placement to the gallery index of its position.
func offerAll(placements []imagePlacement) map[int]int {
	offered := make(map[int]int, len(placements))
	for i := range placements {
		offered[i] = i
	}
	return offered
}

// TestImagePlatformBodies (B0): hand-written Lemmy, PieFed and Mbin bodies
// carry two inline images each among formatting, a link and (Lemmy) a
// spoiler. Unplaced output is today's link fallback; placed output swaps each
// image's link for its #image facet and passes Coves' #image write rules.
func TestImagePlatformBodies(t *testing.T) {
	for _, tc := range []struct {
		name           string
		platform       string
		md             string
		wantText       string
		wantPlacements []imagePlacement
		wantUnplaced   string
		wantPlaced     string
	}{
		{
			name:     "lemmy",
			platform: "lemmy",
			md: "Look at **this** cat:\n\n" +
				"![a cat](https://lemmy.example/pictrs/image/a.png)\n\n" +
				"::: spoiler Answer\nit was a dog\n:::\n\n" +
				"More at [the wiki](https://wiki.example/cats).\n\n" +
				"![](https://lemmy.example/pictrs/image/b.png)",
			wantText: "Look at this cat:\n\na cat\n\nit was a dog\n\nMore at the wiki.\n\nimage",
			wantPlacements: []imagePlacement{
				{url: "https://lemmy.example/pictrs/image/a.png", alt: "a cat", start: 19, end: 24},
				{url: "https://lemmy.example/pictrs/image/b.png", alt: "", start: 59, end: 64},
			},
			wantUnplaced: `[
				{"index":{"byteStart":8,"byteEnd":12},"features":[{"$type":"social.coves.richtext.facet#bold"}]},
				{"index":{"byteStart":19,"byteEnd":24},"features":[{"$type":"social.coves.richtext.facet#link","uri":"https://lemmy.example/pictrs/image/a.png"}]},
				{"index":{"byteStart":26,"byteEnd":38},"features":[{"$type":"social.coves.richtext.facet#spoiler","reason":"Answer"}]},
				{"index":{"byteStart":48,"byteEnd":56},"features":[{"$type":"social.coves.richtext.facet#link","uri":"https://wiki.example/cats"}]},
				{"index":{"byteStart":59,"byteEnd":64},"features":[{"$type":"social.coves.richtext.facet#link","uri":"https://lemmy.example/pictrs/image/b.png"}]}
			]`,
			wantPlaced: `[
				{"index":{"byteStart":8,"byteEnd":12},"features":[{"$type":"social.coves.richtext.facet#bold"}]},
				{"index":{"byteStart":19,"byteEnd":24},"features":[{"$type":"social.coves.richtext.facet#image","index":0}]},
				{"index":{"byteStart":26,"byteEnd":38},"features":[{"$type":"social.coves.richtext.facet#spoiler","reason":"Answer"}]},
				{"index":{"byteStart":48,"byteEnd":56},"features":[{"$type":"social.coves.richtext.facet#link","uri":"https://wiki.example/cats"}]},
				{"index":{"byteStart":59,"byteEnd":64},"features":[{"$type":"social.coves.richtext.facet#image","index":1}]}
			]`,
		},
		{
			// PieFed escapes punctuation on the way out: `https\://` in prose and
			// `\_` in an image destination.
			name:     "piefed",
			platform: "piefed",
			md: `Source: https\://piefed.example/post/9` + "\n\n" +
				`![](https://piefed.example/static/media/x\_1.jpg)` + "\n\n" +
				"*Two* views:\n\n" +
				"![second view](https://piefed.example/static/media/y.jpg)",
			wantText: "Source: https://piefed.example/post/9\n\nimage\n\nTwo views:\n\nsecond view",
			wantPlacements: []imagePlacement{
				{url: "https://piefed.example/static/media/x_1.jpg", alt: "", start: 39, end: 44},
				{url: "https://piefed.example/static/media/y.jpg", alt: "second view", start: 58, end: 69},
			},
			wantUnplaced: `[
				{"index":{"byteStart":8,"byteEnd":37},"features":[{"$type":"social.coves.richtext.facet#link","uri":"https://piefed.example/post/9"}]},
				{"index":{"byteStart":39,"byteEnd":44},"features":[{"$type":"social.coves.richtext.facet#link","uri":"https://piefed.example/static/media/x_1.jpg"}]},
				{"index":{"byteStart":46,"byteEnd":49},"features":[{"$type":"social.coves.richtext.facet#italic"}]},
				{"index":{"byteStart":58,"byteEnd":69},"features":[{"$type":"social.coves.richtext.facet#link","uri":"https://piefed.example/static/media/y.jpg"}]}
			]`,
			wantPlaced: `[
				{"index":{"byteStart":8,"byteEnd":37},"features":[{"$type":"social.coves.richtext.facet#link","uri":"https://piefed.example/post/9"}]},
				{"index":{"byteStart":39,"byteEnd":44},"features":[{"$type":"social.coves.richtext.facet#image","index":0}]},
				{"index":{"byteStart":46,"byteEnd":49},"features":[{"$type":"social.coves.richtext.facet#italic"}]},
				{"index":{"byteStart":58,"byteEnd":69},"features":[{"$type":"social.coves.richtext.facet#image","index":1}]}
			]`,
		},
		{
			// Mbin links an image to its post: `[![alt](img)](href)`. Under D2
			// the outer link is dropped and the image keeps its own link.
			name:     "mbin",
			platform: "mbin",
			md: "Check this:\n\n" +
				"[![a chart](https://mbin.example/media/c.png)](https://mbin.example/m/data/t/1)\n\n" +
				"~~old~~ new: ![fig 2](https://mbin.example/media/d.png)",
			wantText: "Check this:\n\na chart\n\nold new: fig 2",
			wantPlacements: []imagePlacement{
				{url: "https://mbin.example/media/c.png", alt: "a chart", start: 13, end: 20},
				{url: "https://mbin.example/media/d.png", alt: "fig 2", start: 31, end: 36},
			},
			wantUnplaced: `[
				{"index":{"byteStart":13,"byteEnd":20},"features":[{"$type":"social.coves.richtext.facet#link","uri":"https://mbin.example/media/c.png"}]},
				{"index":{"byteStart":22,"byteEnd":25},"features":[{"$type":"social.coves.richtext.facet#strikethrough"}]},
				{"index":{"byteStart":31,"byteEnd":36},"features":[{"$type":"social.coves.richtext.facet#link","uri":"https://mbin.example/media/d.png"}]}
			]`,
			wantPlaced: `[
				{"index":{"byteStart":13,"byteEnd":20},"features":[{"$type":"social.coves.richtext.facet#image","index":0}]},
				{"index":{"byteStart":22,"byteEnd":25},"features":[{"$type":"social.coves.richtext.facet#strikethrough"}]},
				{"index":{"byteStart":31,"byteEnd":36},"features":[{"$type":"social.coves.richtext.facet#image","index":1}]}
			]`,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := convertRichText(tc.md, tc.platform, 10000, 100000)

			assert.Equal(t, tc.wantText, r.text)
			assert.Equal(t, tc.wantText, r.uncut, "nothing was cut")
			assert.Equal(t, 0, r.dropped)
			assert.Equal(t, tc.wantPlacements, r.placements)

			unplaced := resolvedFacets(r.facets, r.placements, nil)
			assert.JSONEq(t, tc.wantUnplaced, facetsJSON(t, unplaced), "unplaced output is today's link fallback")

			placed := resolvedFacets(r.facets, r.placements, map[int]int{0: 0, 1: 1})
			assert.JSONEq(t, tc.wantPlaced, facetsJSON(t, placed))
			require.NotEmpty(t, placed)
			assert.NoError(t, covesCheckImageFacets(placed, covesImagesEmbed(2), len(r.text)),
				"placed output must pass Coves' #image write rules")
		})
	}
}

// TestImagePlacementFromInlineImage (B2): an inline http(s) image is one
// placement over its alt text ("image" when the alt is empty), its URL
// unescaped, with byte offsets; unplaced, it is today's link facet.
func TestImagePlacementFromInlineImage(t *testing.T) {
	for _, tc := range []struct {
		name          string
		md            string
		wantText      string
		wantPlacement imagePlacement
		wantUnplaced  string
	}{
		{
			name:          "alt text",
			md:            "![alt](https://h/a.png)",
			wantText:      "alt",
			wantPlacement: imagePlacement{url: "https://h/a.png", alt: "alt", start: 0, end: 3},
			wantUnplaced:  `[{"index":{"byteStart":0,"byteEnd":3},"features":[{"$type":"social.coves.richtext.facet#link","uri":"https://h/a.png"}]}]`,
		},
		{
			name:          "empty alt renders image",
			md:            "![](https://h/a.png)",
			wantText:      "image",
			wantPlacement: imagePlacement{url: "https://h/a.png", alt: "", start: 0, end: 5},
			wantUnplaced:  `[{"index":{"byteStart":0,"byteEnd":5},"features":[{"$type":"social.coves.richtext.facet#link","uri":"https://h/a.png"}]}]`,
		},
		{
			name:          "escaped destination",
			md:            `![x](https://h/a\_b.png)`,
			wantText:      "x",
			wantPlacement: imagePlacement{url: "https://h/a_b.png", alt: "x", start: 0, end: 1},
			wantUnplaced:  `[{"index":{"byteStart":0,"byteEnd":1},"features":[{"$type":"social.coves.richtext.facet#link","uri":"https://h/a_b.png"}]}]`,
		},
		{
			// "é " is 3 bytes and the cat emoji 4.
			name:          "multibyte offsets",
			md:            "é ![🐱](https://h/a.png)",
			wantText:      "é 🐱",
			wantPlacement: imagePlacement{url: "https://h/a.png", alt: "🐱", start: 3, end: 7},
			wantUnplaced:  `[{"index":{"byteStart":3,"byteEnd":7},"features":[{"$type":"social.coves.richtext.facet#link","uri":"https://h/a.png"}]}]`,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := convertRichText(tc.md, "", 10000, 100000)

			assert.Equal(t, tc.wantText, r.text)
			assert.Equal(t, []imagePlacement{tc.wantPlacement}, r.placements)
			assert.JSONEq(t, tc.wantUnplaced, facetsJSON(t, resolvedFacets(r.facets, r.placements, nil)))
		})
	}
}

// TestImageNonHTTPSchemeNoPlacement (B3): an image whose URL fails the http(s)
// gate keeps its alt text and gets neither a placement nor a facet.
func TestImageNonHTTPSchemeNoPlacement(t *testing.T) {
	for _, md := range []string{
		"![alt](javascript:alert(1))",
		"![alt](ftp://h/a.png)",
	} {
		t.Run(md, func(t *testing.T) {
			r := convertRichText(md, "", 10000, 100000)

			assert.Equal(t, "alt", r.text)
			assert.Empty(t, r.placements)
			assert.Empty(t, r.facets)
			assert.Empty(t, resolvedFacets(r.facets, r.placements, offerAll(r.placements)))
		})
	}
}

// TestImageInCodeOrTableNoPlacement (B4): an image rendered inside a table's
// #codeBlock range, image markdown written as code, and an image whose alt is
// a code span are never placements; offering every placement an index leaves
// today's output.
func TestImageInCodeOrTableNoPlacement(t *testing.T) {
	for _, tc := range []struct {
		name       string
		md         string
		wantText   string
		wantFacets string
	}{
		{
			name:       "table cell",
			md:         "| h |\n|---|\n| ![alt](https://h/a.png) |",
			wantText:   "h\n---\nalt",
			wantFacets: `[{"index":{"byteStart":0,"byteEnd":9},"features":[{"$type":"social.coves.richtext.facet#codeBlock"}]}]`,
		},
		{
			name:       "fenced code block",
			md:         "```\n![alt](https://h/a.png)\n```",
			wantText:   "![alt](https://h/a.png)",
			wantFacets: `[{"index":{"byteStart":0,"byteEnd":23},"features":[{"$type":"social.coves.richtext.facet#codeBlock"}]}]`,
		},
		{
			name:       "inline code span",
			md:         "`![alt](https://h/a.png)`",
			wantText:   "![alt](https://h/a.png)",
			wantFacets: `[{"index":{"byteStart":0,"byteEnd":23},"features":[{"$type":"social.coves.richtext.facet#code"}]}]`,
		},
		{
			// The alt "x" renders as code over the image's whole range [0,1),
			// so the image's link shares the #code facet.
			name:       "code span as alt",
			md:         "![`x`](https://h/a.png)",
			wantText:   "x",
			wantFacets: `[{"index":{"byteStart":0,"byteEnd":1},"features":[{"$type":"social.coves.richtext.facet#code"},{"$type":"social.coves.richtext.facet#link","uri":"https://h/a.png"}]}]`,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := convertRichText(tc.md, "", 10000, 100000)

			assert.Equal(t, tc.wantText, r.text)
			assert.Empty(t, r.placements)
			resolved := resolvedFacets(r.facets, r.placements, offerAll(r.placements))
			assert.JSONEq(t, tc.wantFacets, facetsJSON(t, resolved))
		})
	}
}

// TestImageTruncation (B5): an image whose covered text truncation shortens
// is no placement and keeps today's clamped link facet; one wholly cut has no
// placement and no facet; an image wholly before the cut stays a placement
// and is placed when offered. Both the grapheme cap (which appends "…") and
// the byte cap (which does not) are covered.
func TestImageTruncation(t *testing.T) {
	const oneImage = "ab ![cdef](https://h/a.png)"                      // renders "ab cdef"
	const twoImages = "![one](https://h/1.png) ![two](https://h/2.png)" // renders "one two"
	for _, tc := range []struct {
		name           string
		md             string
		maxGraphemes   int
		maxBytes       int
		wantText       string
		wantPlacements []imagePlacement
		wantResolved   string // with every returned placement offered; "" for no facets
	}{
		{
			name: "grapheme cap keeps part of the alt", md: oneImage, maxGraphemes: 6, maxBytes: 100000,
			wantText:     "ab cd…",
			wantResolved: `[{"index":{"byteStart":3,"byteEnd":5},"features":[{"$type":"social.coves.richtext.facet#link","uri":"https://h/a.png"}]}]`,
		},
		{
			name: "grapheme cap cuts the whole alt", md: oneImage, maxGraphemes: 4, maxBytes: 100000,
			wantText: "ab…",
		},
		{
			name: "grapheme cap keeps an earlier image whole", md: twoImages, maxGraphemes: 6, maxBytes: 100000,
			wantText:       "one t…",
			wantPlacements: []imagePlacement{{url: "https://h/1.png", alt: "one", start: 0, end: 3}},
			wantResolved: `[
				{"index":{"byteStart":0,"byteEnd":3},"features":[{"$type":"social.coves.richtext.facet#image","index":0}]},
				{"index":{"byteStart":4,"byteEnd":5},"features":[{"$type":"social.coves.richtext.facet#link","uri":"https://h/2.png"}]}
			]`,
		},
		{
			name: "byte cap keeps part of the alt", md: oneImage, maxGraphemes: 10000, maxBytes: 5,
			wantText:     "ab cd",
			wantResolved: `[{"index":{"byteStart":3,"byteEnd":5},"features":[{"$type":"social.coves.richtext.facet#link","uri":"https://h/a.png"}]}]`,
		},
		{
			name: "byte cap cuts the whole alt", md: oneImage, maxGraphemes: 10000, maxBytes: 3,
			wantText: "ab",
		},
		{
			name: "byte cap keeps an earlier image whole", md: twoImages, maxGraphemes: 10000, maxBytes: 5,
			wantText:       "one t",
			wantPlacements: []imagePlacement{{url: "https://h/1.png", alt: "one", start: 0, end: 3}},
			wantResolved: `[
				{"index":{"byteStart":0,"byteEnd":3},"features":[{"$type":"social.coves.richtext.facet#image","index":0}]},
				{"index":{"byteStart":4,"byteEnd":5},"features":[{"$type":"social.coves.richtext.facet#link","uri":"https://h/2.png"}]}
			]`,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := convertRichText(tc.md, "", tc.maxGraphemes, tc.maxBytes)

			assert.Equal(t, tc.wantText, r.text)
			if tc.wantPlacements == nil {
				assert.Empty(t, r.placements)
			} else {
				assert.Equal(t, tc.wantPlacements, r.placements)
			}
			resolved := resolvedFacets(r.facets, r.placements, offerAll(r.placements))
			if tc.wantResolved == "" {
				assert.Empty(t, resolved)
			} else {
				assert.JSONEq(t, tc.wantResolved, facetsJSON(t, resolved))
			}
		})
	}
}

// Wire-facet JSON fragments for the expectations below.
const (
	boldFeatureJSON    = `{"$type":"social.coves.richtext.facet#bold"}`
	codeFeatureJSON    = `{"$type":"social.coves.richtext.facet#code"}`
	spoilerFeatureJSON = `{"$type":"social.coves.richtext.facet#spoiler"}`
)

func facetJSONAt(start, end int, features ...string) string {
	return fmt.Sprintf(`{"index":{"byteStart":%d,"byteEnd":%d},"features":[%s]}`, start, end, strings.Join(features, ","))
}

func linkFeatureJSON(uri string) string {
	return fmt.Sprintf(`{"$type":"social.coves.richtext.facet#link","uri":%q}`, uri)
}

func imageFeatureJSON(index int) string {
	return fmt.Sprintf(`{"$type":"social.coves.richtext.facet#image","index":%d}`, index)
}

// countImageFacets counts the facets carrying an #image feature, read through
// the wire JSON so an unexpected facet shape fails instead of panicking.
func countImageFacets(t *testing.T, facets []any) int {
	t.Helper()
	var decoded []struct {
		Features []map[string]any `json:"features"`
	}
	require.NoError(t, json.Unmarshal([]byte(facetsJSON(t, facets)), &decoded))
	count := 0
	for _, facet := range decoded {
		for _, feature := range facet.Features {
			if feature["$type"] == "social.coves.richtext.facet#image" {
				count++
				break
			}
		}
	}
	return count
}

// TestImageFacetCapDropsLatePlacements (B6): over the 200-facet cap the kept
// facets are today's kept set (spoilers first, then the earliest), an image
// whose facet the cap discarded has no facet and no placement, and only the
// kept image is placed.
func TestImageFacetCapDropsLatePlacements(t *testing.T) {
	// 198 "**b** " render "b " each: bold k covers [2k, 2k+1), up to byte 396.
	// Then "x y z s": image x [396,397), image y [398,399), image z
	// [400,401), inline spoiler s [402,403). 202 ranges: the spoiler is kept
	// first, then the 199 earliest others (198 bolds and x); y and z go.
	md := strings.Repeat("**b** ", 198) +
		"![x](https://h/1.png) ![y](https://h/2.png) ![z](https://h/3.png) >!s!<"
	r := convertRichText(md, "", 10000, 100000)

	assert.Equal(t, strings.Repeat("b ", 198)+"x y z s", r.text)
	assert.Equal(t, 2, r.dropped, "202 facet ranges less the 200 kept")
	assert.Equal(t, []imagePlacement{{url: "https://h/1.png", alt: "x", start: 396, end: 397}}, r.placements,
		"images y and z lost their facets to the cap, so they are not placements")

	want := func(imageFeature string) string {
		facets := make([]string, 0, maxFacets)
		for k := range 198 {
			facets = append(facets, facetJSONAt(2*k, 2*k+1, boldFeatureJSON))
		}
		facets = append(facets,
			facetJSONAt(396, 397, imageFeature),
			facetJSONAt(402, 403, spoilerFeatureJSON))
		return "[" + strings.Join(facets, ",") + "]"
	}
	assert.JSONEq(t, want(linkFeatureJSON("https://h/1.png")),
		facetsJSON(t, resolvedFacets(r.facets, r.placements, nil)), "unplaced output is today's")
	assert.JSONEq(t, want(imageFeatureJSON(0)),
		facetsJSON(t, resolvedFacets(r.facets, r.placements, offerAll(r.placements))))
}

// TestImageAfterSpoilerOverflowCut (B6b): more than 200 distinct inline
// spoilers cut the text where the 201st begins; an image after the cut has no
// placement and no facet.
func TestImageAfterSpoilerOverflowCut(t *testing.T) {
	var md strings.Builder
	for n := 0; n <= 200; n++ {
		fmt.Fprintf(&md, ">!s%d!< ", n)
	}
	md.WriteString("![alt](https://h/a.png)")

	// Kept text "s0 s1 … s199", each sN under its own spoiler facet.
	var wantText strings.Builder
	var wantFacets []string
	for n := 0; n < 200; n++ {
		if n > 0 {
			wantText.WriteString(" ")
		}
		word := fmt.Sprintf("s%d", n)
		start := wantText.Len()
		wantText.WriteString(word)
		wantFacets = append(wantFacets, facetJSONAt(start, start+len(word), spoilerFeatureJSON))
	}

	r := convertRichText(md.String(), "", 10000, 100000)

	// s0–s9 are 2 bytes, s10–s99 3, s100–s199 4, plus 199 separating spaces.
	assert.Len(t, r.text, 889)
	assert.Equal(t, wantText.String(), r.text)
	assert.Equal(t, wantText.String()+" s200 alt", r.uncut, "uncut is the whole text before the spoiler-overflow cut")
	assert.Equal(t, 2, r.dropped, "the cut drops spoiler s200 and the image's link")
	assert.Empty(t, r.placements)
	resolved := resolvedFacets(r.facets, r.placements, offerAll(r.placements))
	assert.JSONEq(t, "["+strings.Join(wantFacets, ",")+"]", facetsJSON(t, resolved))
}

// TestLinkedImageDropsOuterLink (B7, D2): a link whose text is exactly one
// image drops its own facet; the image keeps its link when unplaced and is
// only #image when placed. A link with more text than the image keeps its
// facet.
func TestLinkedImageDropsOuterLink(t *testing.T) {
	t.Run("link around only an image", func(t *testing.T) {
		r := convertRichText("[![alt](https://h/a.png)](https://h/page)", "", 10000, 100000)

		assert.Equal(t, "alt", r.text)
		assert.Equal(t, []imagePlacement{{url: "https://h/a.png", alt: "alt", start: 0, end: 3}}, r.placements)
		assert.NotContains(t, facetsJSON(t, r.facets), "https://h/page")
		assert.JSONEq(t, "["+facetJSONAt(0, 3, linkFeatureJSON("https://h/a.png"))+"]",
			facetsJSON(t, resolvedFacets(r.facets, r.placements, nil)))
		assert.JSONEq(t, "["+facetJSONAt(0, 3, imageFeatureJSON(0))+"]",
			facetsJSON(t, resolvedFacets(r.facets, r.placements, map[int]int{0: 0})),
			"placed, no link facet remains at all")
	})
	t.Run("link around text and an image", func(t *testing.T) {
		// "before alt after": the outer link covers [0,16), the image "alt" [7,10).
		r := convertRichText("[before ![alt](https://h/a.png) after](https://h/page)", "", 10000, 100000)

		assert.Equal(t, "before alt after", r.text)
		assert.Equal(t, []imagePlacement{{url: "https://h/a.png", alt: "alt", start: 7, end: 10}}, r.placements)
		assert.JSONEq(t, `[
			{"index":{"byteStart":0,"byteEnd":16},"features":[{"$type":"social.coves.richtext.facet#link","uri":"https://h/page"}]},
			{"index":{"byteStart":7,"byteEnd":10},"features":[{"$type":"social.coves.richtext.facet#link","uri":"https://h/a.png"}]}
		]`, facetsJSON(t, resolvedFacets(r.facets, r.placements, nil)), "today's output")
		assert.JSONEq(t, `[
			{"index":{"byteStart":0,"byteEnd":16},"features":[{"$type":"social.coves.richtext.facet#link","uri":"https://h/page"}]},
			{"index":{"byteStart":7,"byteEnd":10},"features":[{"$type":"social.coves.richtext.facet#image","index":0}]}
		]`, facetsJSON(t, resolvedFacets(r.facets, r.placements, map[int]int{0: 0})))
	})
}

// TestPlacedImageDropsFormatting (B8, Q1): bold, italic and strikethrough do
// not demote an image; placed, no such feature covers any byte of the image
// (a covering span is split around it), and unplaced output is today's.
func TestPlacedImageDropsFormatting(t *testing.T) {
	for _, tc := range []struct {
		name           string
		md             string
		gallery        map[int]int
		wantText       string
		wantPlacements []imagePlacement
		wantUnplaced   string
		wantPlaced     string
	}{
		{
			name:           "bold around the image",
			md:             "**![alt](https://h/a.png)**",
			gallery:        map[int]int{0: 0},
			wantText:       "alt",
			wantPlacements: []imagePlacement{{url: "https://h/a.png", alt: "alt", start: 0, end: 3}},
			wantUnplaced:   `[{"index":{"byteStart":0,"byteEnd":3},"features":[{"$type":"social.coves.richtext.facet#link","uri":"https://h/a.png"},{"$type":"social.coves.richtext.facet#bold"}]}]`,
			wantPlaced:     `[{"index":{"byteStart":0,"byteEnd":3},"features":[{"$type":"social.coves.richtext.facet#image","index":0}]}]`,
		},
		{
			// "before alt after": bold [0,16) splits into "before " and " after".
			name:           "bold around text and the image",
			md:             "**before ![alt](https://h/a.png) after**",
			gallery:        map[int]int{0: 0},
			wantText:       "before alt after",
			wantPlacements: []imagePlacement{{url: "https://h/a.png", alt: "alt", start: 7, end: 10}},
			wantUnplaced: `[
				{"index":{"byteStart":0,"byteEnd":16},"features":[{"$type":"social.coves.richtext.facet#bold"}]},
				{"index":{"byteStart":7,"byteEnd":10},"features":[{"$type":"social.coves.richtext.facet#link","uri":"https://h/a.png"}]}
			]`,
			wantPlaced: `[
				{"index":{"byteStart":0,"byteEnd":7},"features":[{"$type":"social.coves.richtext.facet#bold"}]},
				{"index":{"byteStart":7,"byteEnd":10},"features":[{"$type":"social.coves.richtext.facet#image","index":0}]},
				{"index":{"byteStart":10,"byteEnd":16},"features":[{"$type":"social.coves.richtext.facet#bold"}]}
			]`,
		},
		{
			name:           "strikethrough around the image",
			md:             "~~![alt](https://h/a.png)~~",
			gallery:        map[int]int{0: 0},
			wantText:       "alt",
			wantPlacements: []imagePlacement{{url: "https://h/a.png", alt: "alt", start: 0, end: 3}},
			wantUnplaced:   `[{"index":{"byteStart":0,"byteEnd":3},"features":[{"$type":"social.coves.richtext.facet#link","uri":"https://h/a.png"},{"$type":"social.coves.richtext.facet#strikethrough"}]}]`,
			wantPlaced:     `[{"index":{"byteStart":0,"byteEnd":3},"features":[{"$type":"social.coves.richtext.facet#image","index":0}]}]`,
		},
		{
			name:           "italic around the image",
			md:             "*![alt](https://h/a.png)*",
			gallery:        map[int]int{0: 0},
			wantText:       "alt",
			wantPlacements: []imagePlacement{{url: "https://h/a.png", alt: "alt", start: 0, end: 3}},
			wantUnplaced:   `[{"index":{"byteStart":0,"byteEnd":3},"features":[{"$type":"social.coves.richtext.facet#link","uri":"https://h/a.png"},{"$type":"social.coves.richtext.facet#italic"}]}]`,
			wantPlaced:     `[{"index":{"byteStart":0,"byteEnd":3},"features":[{"$type":"social.coves.richtext.facet#image","index":0}]}]`,
		},
		{
			// The alt renders "ab" with bold over "a" [0,1), inside the image.
			name:           "bold inside the alt",
			md:             "![**a**b](https://h/a.png)",
			gallery:        map[int]int{0: 0},
			wantText:       "ab",
			wantPlacements: []imagePlacement{{url: "https://h/a.png", alt: "ab", start: 0, end: 2}},
			wantUnplaced: `[
				{"index":{"byteStart":0,"byteEnd":2},"features":[{"$type":"social.coves.richtext.facet#link","uri":"https://h/a.png"}]},
				{"index":{"byteStart":0,"byteEnd":1},"features":[{"$type":"social.coves.richtext.facet#bold"}]}
			]`,
			wantPlaced: `[{"index":{"byteStart":0,"byteEnd":2},"features":[{"$type":"social.coves.richtext.facet#image","index":0}]}]`,
		},
		{
			// "one and two": bold [0,11), "one" [0,3), "two" [8,11). Only the
			// second image is placed (gallery index 3): the first keeps its
			// link and the bold now covers "one and " but not "two".
			name:     "partial non-identity map",
			md:       "**![one](https://h/1.png) and ![two](https://h/2.png)**",
			gallery:  map[int]int{1: 3},
			wantText: "one and two",
			wantPlacements: []imagePlacement{
				{url: "https://h/1.png", alt: "one", start: 0, end: 3},
				{url: "https://h/2.png", alt: "two", start: 8, end: 11},
			},
			wantUnplaced: `[
				{"index":{"byteStart":0,"byteEnd":11},"features":[{"$type":"social.coves.richtext.facet#bold"}]},
				{"index":{"byteStart":0,"byteEnd":3},"features":[{"$type":"social.coves.richtext.facet#link","uri":"https://h/1.png"}]},
				{"index":{"byteStart":8,"byteEnd":11},"features":[{"$type":"social.coves.richtext.facet#link","uri":"https://h/2.png"}]}
			]`,
			wantPlaced: `[
				{"index":{"byteStart":0,"byteEnd":8},"features":[{"$type":"social.coves.richtext.facet#bold"}]},
				{"index":{"byteStart":0,"byteEnd":3},"features":[{"$type":"social.coves.richtext.facet#link","uri":"https://h/1.png"}]},
				{"index":{"byteStart":8,"byteEnd":11},"features":[{"$type":"social.coves.richtext.facet#image","index":3}]}
			]`,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := convertRichText(tc.md, "", 10000, 100000)

			assert.Equal(t, tc.wantText, r.text)
			assert.Equal(t, tc.wantPlacements, r.placements)
			assert.JSONEq(t, tc.wantUnplaced, facetsJSON(t, resolvedFacets(r.facets, r.placements, nil)),
				"unplaced output is today's, formatting included")
			assert.JSONEq(t, tc.wantPlaced, facetsJSON(t, resolvedFacets(r.facets, r.placements, tc.gallery)))
		})
	}
}

// TestPlacedImageSplitRespectsFacetCap (B8, Q1): splitting bold around a
// placed image adds a facet; at the cap the latest facet gives way.
func TestPlacedImageSplitRespectsFacetCap(t *testing.T) {
	// "before alt after" then 198 " c" code spans: code k covers
	// [17+2k, 18+2k), the last (k=197) [411,412). Converted: bold [0,16),
	// image link [7,10) and 198 code facets = 200.
	md := "**before ![alt](https://h/a.png) after**" + strings.Repeat(" `c`", 198)
	r := convertRichText(md, "", 10000, 100000)

	require.Len(t, r.facets, maxFacets)
	assert.Equal(t, 0, r.dropped)
	assert.Equal(t, []imagePlacement{{url: "https://h/a.png", alt: "alt", start: 7, end: 10}}, r.placements)

	placed, dropped := resolveImagePlacements(r.facets, r.placements, map[int]int{0: 0})
	require.Len(t, placed, maxFacets, "bold, #image, bold and 197 code spans")
	assert.Equal(t, 1, dropped, "the split's extra facet is counted as dropped")
	assert.JSONEq(t, `[
		{"index":{"byteStart":0,"byteEnd":7},"features":[{"$type":"social.coves.richtext.facet#bold"}]},
		{"index":{"byteStart":7,"byteEnd":10},"features":[{"$type":"social.coves.richtext.facet#image","index":0}]},
		{"index":{"byteStart":10,"byteEnd":16},"features":[{"$type":"social.coves.richtext.facet#bold"}]}
	]`, facetsJSON(t, placed[:3]))
	assert.JSONEq(t, "["+facetJSONAt(17, 18, codeFeatureJSON)+"]", facetsJSON(t, placed[3:4]), "first code span")
	assert.JSONEq(t, "["+facetJSONAt(409, 410, codeFeatureJSON)+"]", facetsJSON(t, placed[199:]), "code span k=196 is the last kept")
	assert.NotContains(t, facetsJSON(t, placed), `"byteStart":411`, "the last code span is dropped")
}

// TestPlacedImageSurvivesSplitAtFacetCap (B8, Q1): when a split pushes the
// resolved output past the cap, a code span gives way, never a placed
// image's #image facet.
func TestPlacedImageSurvivesSplitAtFacetCap(t *testing.T) {
	// "before a after" then 197 " c" code spans and " z": bold [0,14), image
	// "a" [7,8), code k covers [15+2k, 16+2k) (the last, k=196, [407,408)),
	// image "z" [409,410). Converted: bold, two image links and 197 code
	// facets = 200.
	md := "**before ![a](https://h/1.png) after**" + strings.Repeat(" `c`", 197) + " ![z](https://h/2.png)"
	r := convertRichText(md, "", 10000, 100000)

	require.Len(t, r.facets, maxFacets)
	assert.Equal(t, 0, r.dropped)
	assert.Equal(t, []imagePlacement{
		{url: "https://h/1.png", alt: "a", start: 7, end: 8},
		{url: "https://h/2.png", alt: "z", start: 409, end: 410},
	}, r.placements)

	// Split: bold, #image 0, bold, 197 code spans, #image 1 = 201; the last
	// code span [407,408) is dropped.
	want := []string{
		facetJSONAt(0, 7, boldFeatureJSON),
		facetJSONAt(7, 8, imageFeatureJSON(0)),
		facetJSONAt(8, 14, boldFeatureJSON),
	}
	for k := 0; k < 196; k++ {
		want = append(want, facetJSONAt(15+2*k, 16+2*k, codeFeatureJSON))
	}
	want = append(want, facetJSONAt(409, 410, imageFeatureJSON(1)))

	placed, dropped := resolveImagePlacements(r.facets, r.placements, map[int]int{0: 0, 1: 1})
	assert.JSONEq(t, "["+strings.Join(want, ",")+"]", facetsJSON(t, placed))
	assert.Equal(t, 1, dropped, "only the last code span is dropped")
}

// TestResolverFacetCapKeepsSpoiler (B8, Q1): the resolver's cap keeps a
// spoiler first, like the conversion's cap; the latest other facet gives way.
func TestResolverFacetCapKeepsSpoiler(t *testing.T) {
	// "before alt after" then 197 " c" code spans and " s": bold [0,16), image
	// "alt" [7,10), code k covers [17+2k, 18+2k) (the last, k=196, [409,410)),
	// spoiler "s" [411,412). Converted: bold, image link, 197 code facets and
	// the spoiler = 200.
	md := "**before ![alt](https://h/a.png) after**" + strings.Repeat(" `c`", 197) + " >!s!<"
	r := convertRichText(md, "", 10000, 100000)

	require.Len(t, r.facets, maxFacets)
	assert.Equal(t, 0, r.dropped)
	assert.Equal(t, []imagePlacement{{url: "https://h/a.png", alt: "alt", start: 7, end: 10}}, r.placements)

	// Split: bold, #image, bold, 197 code spans, spoiler = 201; the last code
	// span [409,410) is dropped and the spoiler kept.
	want := []string{
		facetJSONAt(0, 7, boldFeatureJSON),
		facetJSONAt(7, 10, imageFeatureJSON(0)),
		facetJSONAt(10, 16, boldFeatureJSON),
	}
	for k := 0; k < 196; k++ {
		want = append(want, facetJSONAt(17+2*k, 18+2*k, codeFeatureJSON))
	}
	want = append(want, facetJSONAt(411, 412, spoilerFeatureJSON))

	placed, dropped := resolveImagePlacements(r.facets, r.placements, map[int]int{0: 0})
	assert.JSONEq(t, "["+strings.Join(want, ",")+"]", facetsJSON(t, placed))
	assert.Equal(t, 1, dropped, "only the last code span is dropped")
}

// TestImageInSpoilerNoPlacement (B9, Q1): an image inside a spoiler, or one
// whose alt text holds a spoiler, is no placement: placed, its spoilered text
// would move into the gallery image's alt and show unhidden. Offering every
// placement an index leaves today's output.
func TestImageInSpoilerNoPlacement(t *testing.T) {
	for _, tc := range []struct {
		name       string
		md         string
		wantText   string
		wantFacets string
	}{
		{
			name:       "lemmy spoiler block",
			md:         "::: spoiler title\n![alt](https://h/a.png)\n:::",
			wantText:   "alt",
			wantFacets: `[{"index":{"byteStart":0,"byteEnd":3},"features":[{"$type":"social.coves.richtext.facet#link","uri":"https://h/a.png"},{"$type":"social.coves.richtext.facet#spoiler","reason":"title"}]}]`,
		},
		{
			name:       "inline spoiler",
			md:         ">!![alt](https://h/a.png)!<",
			wantText:   "alt",
			wantFacets: `[{"index":{"byteStart":0,"byteEnd":3},"features":[{"$type":"social.coves.richtext.facet#link","uri":"https://h/a.png"},{"$type":"social.coves.richtext.facet#spoiler"}]}]`,
		},
		{
			// "x secret y": link [0,10), spoiler over "secret" [2,8).
			name:       "spoiler inside alt",
			md:         "![x >!secret!< y](https://x.test/a.png)",
			wantText:   "x secret y",
			wantFacets: `[{"index":{"byteStart":0,"byteEnd":10},"features":[{"$type":"social.coves.richtext.facet#link","uri":"https://x.test/a.png"}]},{"index":{"byteStart":2,"byteEnd":8},"features":[{"$type":"social.coves.richtext.facet#spoiler"}]}]`,
		},
		{
			// "a s c": the outer image's link [0,5); the nested image's alt
			// "s" [2,3) is spoilered and keeps the nested link.
			name:       "nested image with spoilered alt",
			md:         "![a ![>!s!<](https://x.test/b.png) c](https://x.test/a.png)",
			wantText:   "a s c",
			wantFacets: `[{"index":{"byteStart":0,"byteEnd":5},"features":[{"$type":"social.coves.richtext.facet#link","uri":"https://x.test/a.png"}]},{"index":{"byteStart":2,"byteEnd":3},"features":[{"$type":"social.coves.richtext.facet#spoiler"},{"$type":"social.coves.richtext.facet#link","uri":"https://x.test/b.png"}]}]`,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := convertRichText(tc.md, "", 10000, 100000)

			assert.Equal(t, tc.wantText, r.text)
			assert.Empty(t, r.placements)
			resolved := resolvedFacets(r.facets, r.placements, offerAll(r.placements))
			assert.JSONEq(t, tc.wantFacets, facetsJSON(t, resolved))
		})
	}
}

// TestPlacedOutputPassesCovesImageRules (B10, O4): every placement assigned
// 0..n-1 against an images embed of n passes Coves' #image write rules; a
// heading or quote over exactly the image keeps its feature on its own facet.
func TestPlacedOutputPassesCovesImageRules(t *testing.T) {
	for _, tc := range []struct {
		name       string
		md         string
		images     int
		wantPlaced string // checked literally when set
	}{
		{name: "several images", md: "![a](https://h/1.png) text ![b](https://h/2.png)\n\n![](https://h/3.png)", images: 3},
		{
			name:   "image alone in a heading",
			md:     "# ![alt](https://h/a.png)",
			images: 1,
			wantPlaced: `[
				{"index":{"byteStart":0,"byteEnd":3},"features":[{"$type":"social.coves.richtext.facet#image","index":0}]},
				{"index":{"byteStart":0,"byteEnd":3},"features":[{"$type":"social.coves.richtext.facet#heading","level":1}]}
			]`,
		},
		{
			name:   "image alone in a quote",
			md:     "> ![alt](https://h/a.png)",
			images: 1,
			wantPlaced: `[
				{"index":{"byteStart":0,"byteEnd":3},"features":[{"$type":"social.coves.richtext.facet#image","index":0}]},
				{"index":{"byteStart":0,"byteEnd":3},"features":[{"$type":"social.coves.richtext.facet#blockquote","level":1}]}
			]`,
		},
		{name: "bold-wrapped image", md: "**![alt](https://h/a.png)**", images: 1},
		{name: "linked image", md: "[![alt](https://h/a.png)](https://h/page)", images: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := convertRichText(tc.md, "", 10000, 100000)
			require.Len(t, r.placements, tc.images)

			placed := resolvedFacets(r.facets, r.placements, offerAll(r.placements))
			assert.Equal(t, tc.images, countImageFacets(t, placed), "every placement carries one #image facet")
			if tc.wantPlaced != "" {
				assert.JSONEq(t, tc.wantPlaced, facetsJSON(t, placed))
			}
			assert.NoError(t, covesCheckImageFacets(placed, covesImagesEmbed(tc.images), len(r.text)))
		})
	}
	t.Run("copy rejects #image with a second feature", func(t *testing.T) {
		facets := []any{map[string]any{
			"index": map[string]any{"byteStart": 0, "byteEnd": 3},
			"features": []any{
				map[string]any{"$type": "social.coves.richtext.facet#image", "index": 0},
				map[string]any{"$type": "social.coves.richtext.facet#bold"},
			},
		}}
		assert.ErrorIs(t, covesCheckImageFacets(facets, covesImagesEmbed(1), 3), errCovesInvalidImageFacet)
	})
}

// TestHiddenRangeEdges: spoiler ranges demote a placement they intersect,
// code ranges one they contain. Adjacent spoilers, overlapping spoilers and
// gaps between them, and code containment against overlapping code ranges.
func TestHiddenRangeEdges(t *testing.T) {
	spoiler := map[string]any{"$type": facetTypePrefix + "spoiler"}
	code := map[string]any{"$type": facetTypePrefix + "code"}
	spans := []facetSpan{
		// Out of order on purpose: overlapping spoilers [10,15) and [12,20),
		// adjacent spoilers [30,35) and [35,40).
		{start: 12, end: 20, feature: spoiler},
		{start: 35, end: 40, feature: spoiler},
		{start: 10, end: 15, feature: spoiler},
		{start: 30, end: 35, feature: spoiler},
		// Code [50,60) with a nested code range [52,55).
		{start: 52, end: 55, feature: code},
		{start: 50, end: 60, feature: code},
	}
	for _, tc := range []struct {
		start, end int
		placed     bool
	}{
		{0, 10, true},   // ends where the first spoiler starts
		{0, 11, false},  // one byte into the first spoiler
		{14, 18, false}, // inside the overlap's second range
		{19, 22, false}, // last byte of the merged spoiler
		{20, 30, true},  // the whole gap between spoilers
		{34, 36, false}, // straddles the adjacent spoilers
		{40, 45, true},  // starts where the adjacent pair ends
		{5, 45, false},  // covers every spoiler
		{50, 60, false}, // exactly the code range
		{53, 54, false}, // inside the nested code range
		{48, 52, true},  // overlaps code without being inside it
		{58, 62, true},  // overlaps code's end without being inside it
		{60, 61, true},  // after the code range
	} {
		t.Run(fmt.Sprintf("%d-%d", tc.start, tc.end), func(t *testing.T) {
			in := []imagePlacement{{url: "https://h/x", start: tc.start, end: tc.end}}
			got := placementsOutsideHiddenRanges(in, append([]facetSpan(nil), spans...))
			if tc.placed {
				assert.Len(t, got, 1)
			} else {
				assert.Empty(t, got)
			}
		})
	}
}

// TestManyPlacementsConvertInLinearTime: the direct paths convert a federated
// body up to the 1 MiB inbox limit whole. 55k images (55k placements and 55k
// link spans) must not cost placements times spans.
func TestManyPlacementsConvertInLinearTime(t *testing.T) {
	md := strings.Repeat("![x](https://h/x) ", 55000) + ">!s!<"
	start := time.Now()
	r := convertRichText(md, "", math.MaxInt32, math.MaxInt32)
	elapsed := time.Since(start)

	assert.NotEmpty(t, r.placements)
	assert.Less(t, elapsed, 2*time.Second)
}
