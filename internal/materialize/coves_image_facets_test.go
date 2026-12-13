package materialize

// Test-only copy of Coves' #image facet write rules, so Tidepool tests can
// check that converter output is a facet set Coves accepts.
//
// Source: Coves commit 30f87728, internal/core/richtext/image_facets.go
// (CheckImageFacets, imageFacetRules, newImageFacetRules, check, imageFacet,
// hasFeature, facetRange) and internal/core/richtext/facets.go (jsonInt,
// featureTypeCodeBlock), and internal/atproto/embedblobs/canonical.go
// (MainGallery): an images embed is its own gallery; an imagesWithAttachment
// embed's gallery is its images object when that object's $type is absent
// or social.coves.embed.images. Symbols carry a coves prefix so they cannot
// collide with package materialize; the logic is otherwise identical. Keep
// in step with Coves.

import (
	"encoding/json"
	"errors"
	"fmt"
	"math"
)

var errCovesInvalidImageFacet = errors.New("invalid image facet")

const (
	covesFeatureTypeImage              = "social.coves.richtext.facet#image"
	covesFeatureTypeCode               = "social.coves.richtext.facet#code"
	covesFeatureTypeCodeBlock          = "social.coves.richtext.facet#codeBlock"
	covesEmbedTypeImages               = "social.coves.embed.images"
	covesEmbedTypeImagesWithAttachment = "social.coves.embed.imagesWithAttachment"
)

// covesMainGallery is embedblobs.MainGallery.
func covesMainGallery(embed map[string]any) (map[string]any, bool) {
	switch embed["$type"] {
	case covesEmbedTypeImages:
		return embed, true
	case covesEmbedTypeImagesWithAttachment:
		gallery, isObject := embed["images"].(map[string]any)
		if !isObject {
			return nil, false
		}
		if value, present := gallery["$type"]; present && value != covesEmbedTypeImages {
			return nil, false
		}
		return gallery, true
	}
	return nil, false
}

// covesCheckImageFacets is Coves' CheckImageFacets.
func covesCheckImageFacets(facets []interface{}, embed map[string]interface{}, contentByteLen int) error {
	rules := covesNewImageFacetRules(facets, embed)
	rules.contentByteLen = contentByteLen
	for i, entry := range facets {
		facet, features, ok := covesImageFacet(entry)
		if !ok {
			continue
		}
		if err := rules.check(facet, features); err != nil {
			return fmt.Errorf("facet %d: %w: %s", i, errCovesInvalidImageFacet, err)
		}
	}
	return nil
}

type covesImageFacetRules struct {
	contentByteLen int
	imageCount     int  // number of images in the main gallery
	hasImages      bool // the main gallery is an images embed with an images array
	codeRanges     []covesByteRange
	placed         map[int]bool
}

type covesByteRange struct{ start, end int }

func covesNewImageFacetRules(facets []interface{}, embed map[string]interface{}) *covesImageFacetRules {
	rules := &covesImageFacetRules{placed: make(map[int]bool)}
	if gallery, ok := covesMainGallery(embed); ok {
		if images, ok := gallery["images"].([]interface{}); ok {
			rules.hasImages = true
			rules.imageCount = len(images)
		}
	}
	for _, entry := range facets {
		facet, ok := entry.(map[string]interface{})
		if !ok {
			continue
		}
		features, _ := facet["features"].([]interface{})
		if !covesHasFeature(features, covesFeatureTypeCode) && !covesHasFeature(features, covesFeatureTypeCodeBlock) {
			continue
		}
		if r, err := covesFacetRange(facet); err == nil {
			rules.codeRanges = append(rules.codeRanges, r)
		}
	}
	return rules
}

func (r *covesImageFacetRules) check(facet map[string]interface{}, features []interface{}) error {
	if len(features) != 1 {
		return errors.New("#image must be the only feature in its facet")
	}
	span, err := covesFacetRange(facet)
	if err != nil {
		return err
	}
	if span.end > r.contentByteLen {
		return fmt.Errorf("range [%d, %d) runs past the content (%d bytes)", span.start, span.end, r.contentByteLen)
	}
	for _, code := range r.codeRanges {
		if code.start <= span.start && span.end <= code.end {
			return errors.New("range lies inside a #code or #codeBlock range")
		}
	}

	feature, _ := features[0].(map[string]interface{})
	index, err := covesJSONInt(feature["index"])
	if err != nil {
		return fmt.Errorf("index %w", err)
	}
	if !r.hasImages {
		return fmt.Errorf("index %d needs a %s embed", index, covesEmbedTypeImages)
	}
	if index < 0 || index >= r.imageCount {
		return fmt.Errorf("index %d does not name an image of the embed (%d images)", index, r.imageCount)
	}
	if r.placed[index] {
		return fmt.Errorf("index %d is placed more than once", index)
	}
	r.placed[index] = true
	return nil
}

func covesImageFacet(entry interface{}) (map[string]interface{}, []interface{}, bool) {
	facet, ok := entry.(map[string]interface{})
	if !ok {
		return nil, nil, false
	}
	features, _ := facet["features"].([]interface{})
	if !covesHasFeature(features, covesFeatureTypeImage) {
		return nil, nil, false
	}
	return facet, features, true
}

func covesHasFeature(features []interface{}, featureType string) bool {
	for _, raw := range features {
		feature, ok := raw.(map[string]interface{})
		if !ok {
			continue
		}
		if t, _ := feature["$type"].(string); t == featureType {
			return true
		}
	}
	return false
}

func covesFacetRange(facet map[string]interface{}) (covesByteRange, error) {
	index, ok := facet["index"].(map[string]interface{})
	if !ok {
		return covesByteRange{}, errors.New("missing index object")
	}
	start, err := covesJSONInt(index["byteStart"])
	if err != nil {
		return covesByteRange{}, fmt.Errorf("index.byteStart %w", err)
	}
	end, err := covesJSONInt(index["byteEnd"])
	if err != nil {
		return covesByteRange{}, fmt.Errorf("index.byteEnd %w", err)
	}
	if start < 0 || end <= start {
		return covesByteRange{}, fmt.Errorf("range [%d, %d) is empty or negative", start, end)
	}
	return covesByteRange{start: start, end: end}, nil
}

func covesJSONInt(v interface{}) (int, error) {
	switch n := v.(type) {
	case float64:
		if n != math.Trunc(n) || n < math.MinInt32 || n > math.MaxInt32 {
			return 0, fmt.Errorf("must be an integer (got %v)", n)
		}
		return int(n), nil
	case int:
		if n < math.MinInt32 || n > math.MaxInt32 {
			return 0, fmt.Errorf("must be an integer (got %v)", n)
		}
		return n, nil
	case int64:
		if n < math.MinInt32 || n > math.MaxInt32 {
			return 0, fmt.Errorf("must be an integer (got %v)", n)
		}
		return int(n), nil
	case json.Number:
		i, err := n.Int64()
		if err != nil || i < math.MinInt32 || i > math.MaxInt32 {
			return 0, fmt.Errorf("must be an integer (got %v)", n)
		}
		return int(i), nil
	case nil:
		return 0, errors.New("is required")
	default:
		return 0, fmt.Errorf("must be an integer (got %T)", v)
	}
}

// covesImagesEmbed builds a social.coves.embed.images embed with n images,
// the fixture gallery the #image rules count against.
func covesImagesEmbed(n int) map[string]any {
	images := make([]any, n)
	for i := range images {
		images[i] = map[string]any{"alt": ""}
	}
	return map[string]any{"$type": covesEmbedTypeImages, "images": images}
}
